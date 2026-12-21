/*
 * Copyright (c) 2026 HexoKit Contributors
 *
 * Permission to use, copy, modify, and distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF MIND, USE, DATA OR PROFITS, WHETHER
 * IN AN ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING
 * OUT OF OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */

#include <sys/types.h>

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <event.h>
#include <fcntl.h>
#include <paths.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "tmux.h"

/*
 * Binary stream multiplexer (stream-mux) over plain stdin/stdout pipes.
 *
 * Wire framing (both directions):
 *   [u8 op][u32 BE stream_id][u32 BE payload_len][payload (payload_len bytes)]
 */

#define STREAM_MUX_HDR_SIZE		9
#define STREAM_MUX_MAX_PAYLOAD		(1024 * 1024)
#define STREAM_MUX_CHUNK_SIZE		16384
#define STREAM_MUX_DEFAULT_CREDIT	65536
#define STREAM_MUX_MAX_CREDIT		(2 * 1024 * 1024)
#define STREAM_MUX_OUT_HIGH		(2 * 1024 * 1024)
#define STREAM_MUX_OUT_LOW		4096
#define STREAM_MUX_MAX_PING		64

/* Adaptive 60 Hz frame pacing thresholds. */
#define STREAM_MUX_IMMEDIATE_MAX	256
#define STREAM_MUX_IMMEDIATE_MAX_FLUSHES 4
#define STREAM_MUX_FRAME_MS		16
#define STREAM_MUX_SYNC_MAX_MS		32
#define STREAM_MUX_MAX_SYNC_HOLD	(4 * STREAM_MUX_CHUNK_SIZE)

/* Client -> Server opcodes. */
#define STREAM_MUX_OP_OPEN		0x01
#define STREAM_MUX_OP_SWITCH		0x02
#define STREAM_MUX_OP_DATA_IN		0x03
#define STREAM_MUX_OP_RESIZE		0x04
#define STREAM_MUX_OP_CLOSE		0x05
#define STREAM_MUX_OP_CREDIT		0x06
#define STREAM_MUX_OP_PING		0x07

/* Server -> Client opcodes. */
#define STREAM_MUX_OP_HELLO		0x80
#define STREAM_MUX_OP_OPENED		0x81
#define STREAM_MUX_OP_DATA_OUT		0x82
#define STREAM_MUX_OP_CLOSED		0x83
#define STREAM_MUX_OP_PONG		0x84

/* Close codes. */
#define STREAM_MUX_CLOSE_NORMAL		1000
#define STREAM_MUX_CLOSE_ATTACH_FAILED	4001
#define STREAM_MUX_CLOSE_NOT_FOUND	4004

RB_HEAD(stream_mux_streams, client);

struct stream_mux {
	struct client		*host;
	struct bufferevent	*read_event;
	struct bufferevent	*write_event;
	struct stream_mux_streams streams;
	int			 closing;

	TAILQ_ENTRY(stream_mux)	 entry;
};

struct stream_mux_caps_entry {
	char					*name;
	char					**caps;
	u_int					 ncaps;
	TAILQ_ENTRY(stream_mux_caps_entry)	 entry;
};

struct stream_mux_open_args {
	char		*window_id;
	int		 has_cols;
	u_int		 cols;
	int		 has_rows;
	u_int		 rows;
	int		 isolate;
	int		 no_select;
	char		*term;
	int		 has_initial_credit;
	uint32_t	 initial_credit;
};

static TAILQ_HEAD(, stream_mux) stream_mux_list =
    TAILQ_HEAD_INITIALIZER(stream_mux_list);
static TAILQ_HEAD(, stream_mux_caps_entry) stream_mux_caps_cache =
    TAILQ_HEAD_INITIALIZER(stream_mux_caps_cache);

static int
stream_mux_cmp(struct client *c1, struct client *c2)
{
	if (c1->mux_stream_id < c2->mux_stream_id)
		return (-1);
	if (c1->mux_stream_id > c2->mux_stream_id)
		return (1);
	return (0);
}
RB_GENERATE_STATIC(stream_mux_streams, client, mux_entry, stream_mux_cmp);

static enum cmd_retval	cmd_stream_mux_exec(struct cmd *, struct cmdq_item *);

const struct cmd_entry cmd_stream_mux_entry = {
	.name = "stream-mux",
	.alias = NULL,

	.args = { "", 0, 0, NULL },
	.usage = "",

	.flags = 0,
	.exec = cmd_stream_mux_exec
};

/* Built-in xterm-256color fallback if system terminfo lookup fails. */
static const char *const stream_mux_fallback_caps[] = {
	"am=1",
	"bce=1",
	"xenl=1",
	"XT=1",
	"Tc=1",
	"colors=256",
	"clear=\033[H\033[2J",
	"cup=\033[%i%p1%d;%p2%dH",
	"csr=\033[%i%p1%d;%p2%dr",
	"sgr0=\033(B\033[m",
	"bold=\033[1m",
	"dim=\033[2m",
	"sitm=\033[3m",
	"ritm=\033[23m",
	"smul=\033[4m",
	"rmul=\033[24m",
	"blink=\033[5m",
	"rev=\033[7m",
	"invis=\033[8m",
	"smso=\033[7m",
	"rmso=\033[27m",
	"el=\033[K",
	"el1=\033[1K",
	"ed=\033[J",
	"il=\033[%p1%dL",
	"il1=\033[L",
	"dl=\033[%p1%dM",
	"dl1=\033[M",
	"ich=\033[%p1%d@",
	"dch=\033[%p1%dP",
	"dch1=\033[P",
	"ech=\033[%p1%dX",
	"cuu=\033[%p1%dA",
	"cuu1=\033[A",
	"cud=\033[%p1%dB",
	"cud1=\n",
	"cuf=\033[%p1%dC",
	"cuf1=\033[C",
	"cub=\033[%p1%dD",
	"cub1=\b",
	"hpa=\033[%i%p1%dG",
	"vpa=\033[%i%p1%dd",
	"cr=\r",
	"ind=\n",
	"indn=\033[%p1%dS",
	"ri=\033M",
	"rin=\033[%p1%dT",
	"cnorm=\033[?12l\033[?25h",
	"civis=\033[?25l",
	"smkx=\033[?1h\033=",
	"rmkx=\033[?1l\033>",
	"smcup=\033[?1049h\033[22;0;0t",
	"rmcup=\033[?1049l\033[23;0;0t",
	"op=\033[39;49m",
	"kmous=\033[M",
	"kcuu1=\033OA",
	"kcud1=\033OB",
	"kcuf1=\033OC",
	"kcub1=\033OD",
	"khome=\033OH",
	"kend=\033OF",
	"kpp=\033[5~",
	"knp=\033[6~",
	"kdch1=\033[3~",
	"kich1=\033[2~",
	"kbs=\177",
	"kcbt=\033[Z",
	"kf1=\033OP",
	"kf2=\033OQ",
	"kf3=\033OR",
	"kf4=\033OS",
	"kf5=\033[15~",
	"kf6=\033[17~",
	"kf7=\033[18~",
	"kf8=\033[19~",
	"kf9=\033[20~",
	"kf10=\033[21~",
	"kf11=\033[23~",
	"kf12=\033[24~",
	NULL
};

static void	stream_mux_flush_client_now(struct client *, int);
static void	stream_mux_cancel_flush_timer(struct client *);
static void	stream_mux_arm_flush_timer(struct client *, uint64_t, uint64_t);
static void	stream_mux_teardown_all(struct stream_mux *, int, const char *);
static void	stream_mux_process_input(struct stream_mux *);

/* Free cached terminfo capability lists when no mux connections remain. */
static void
stream_mux_free_caps_cache(void)
{
	struct stream_mux_caps_entry	*ent, *ent1;

	TAILQ_FOREACH_SAFE(ent, &stream_mux_caps_cache, entry, ent1) {
		TAILQ_REMOVE(&stream_mux_caps_cache, ent, entry);
		free(ent->name);
		tty_term_free_list(ent->caps, ent->ncaps);
		free(ent);
	}
}

/* Load (and cache) terminfo capability list for term_name. */
static void
stream_mux_get_caps(const char *term_name, char ***caps_out, u_int *ncaps_out)
{
	struct stream_mux_caps_entry	*ent;
	char				**caps = NULL, *cause = NULL;
	u_int				 ncaps = 0, i;
	int				 devnull;

	if (term_name == NULL || *term_name == '\0')
		term_name = "xterm-256color";

	TAILQ_FOREACH(ent, &stream_mux_caps_cache, entry) {
		if (strcmp(ent->name, term_name) == 0) {
			*caps_out = ent->caps;
			*ncaps_out = ent->ncaps;
			return;
		}
	}

	devnull = open(_PATH_DEVNULL, O_WRONLY);
	if (devnull != -1) {
		if (tty_term_read_list(term_name, devnull, &caps, &ncaps,
		    &cause) != 0) {
			free(cause);
			cause = NULL;
			caps = NULL;
			ncaps = 0;
			if (strcmp(term_name, "xterm-256color") != 0) {
				if (tty_term_read_list("xterm-256color",
				    devnull, &caps, &ncaps, &cause) != 0) {
					free(cause);
					caps = NULL;
					ncaps = 0;
				}
			}
		}
		close(devnull);
	}

	if (caps == NULL || ncaps == 0) {
		ncaps = 0;
		for (i = 0; stream_mux_fallback_caps[i] != NULL; i++)
			ncaps++;
		caps = xcalloc(ncaps, sizeof *caps);
		for (i = 0; i < ncaps; i++)
			caps[i] = xstrdup(stream_mux_fallback_caps[i]);
	}

	ent = xcalloc(1, sizeof *ent);
	ent->name = xstrdup(term_name);
	ent->caps = caps;
	ent->ncaps = ncaps;
	TAILQ_INSERT_TAIL(&stream_mux_caps_cache, ent, entry);

	*caps_out = ent->caps;
	*ncaps_out = ent->ncaps;
}

/* JSON-escape a UTF-8 string (without surrounding quotes). */
static char *
stream_mux_json_escape(const char *s)
{
	struct evbuffer	*evb;
	const u_char	*p;
	char		*out;
	size_t		 len;

	if (s == NULL)
		return (xstrdup(""));

	evb = evbuffer_new();
	if (evb == NULL)
		fatal("out of memory");

	for (p = (const u_char *)s; *p != '\0'; p++) {
		switch (*p) {
		case '"':
			evbuffer_add(evb, "\\\"", 2);
			break;
		case '\\':
			evbuffer_add(evb, "\\\\", 2);
			break;
		case '\b':
			evbuffer_add(evb, "\\b", 2);
			break;
		case '\f':
			evbuffer_add(evb, "\\f", 2);
			break;
		case '\n':
			evbuffer_add(evb, "\\n", 2);
			break;
		case '\r':
			evbuffer_add(evb, "\\r", 2);
			break;
		case '\t':
			evbuffer_add(evb, "\\t", 2);
			break;
		default:
			if (*p < 0x20)
				evbuffer_add_printf(evb, "\\u%04x", *p);
			else
				evbuffer_add(evb, p, 1);
			break;
		}
	}

	len = EVBUFFER_LENGTH(evb);
	out = xmalloc(len + 1);
	if (len > 0)
		memcpy(out, EVBUFFER_DATA(evb), len);
	out[len] = '\0';
	evbuffer_free(evb);
	return (out);
}

/* Skip JSON whitespace. */
static void
mux_json_skip_ws(const char *buf, size_t len, size_t *pos)
{
	while (*pos < len &&
	    (buf[*pos] == ' ' || buf[*pos] == '\t' ||
	     buf[*pos] == '\n' || buf[*pos] == '\r'))
		(*pos)++;
}

/* Parse a JSON string token into a newly allocated NUL-terminated buffer. */
static int
mux_json_parse_string(const char *buf, size_t len, size_t *pos, char **out)
{
	struct evbuffer	*evb;
	char		 ch, *res;
	size_t		 rlen;
	unsigned int	 cp;
	int		 i;

	if (*pos >= len || buf[*pos] != '"')
		return (-1);
	(*pos)++;

	evb = evbuffer_new();
	if (evb == NULL)
		fatal("out of memory");

	while (*pos < len) {
		ch = buf[(*pos)++];
		if (ch == '"') {
			rlen = EVBUFFER_LENGTH(evb);
			res = xmalloc(rlen + 1);
			if (rlen > 0)
				memcpy(res, EVBUFFER_DATA(evb), rlen);
			res[rlen] = '\0';
			evbuffer_free(evb);
			*out = res;
			return (0);
		}
		if ((u_char)ch < 0x20) {
			evbuffer_free(evb);
			return (-1);
		}
		if (ch == '\\') {
			if (*pos >= len) {
				evbuffer_free(evb);
				return (-1);
			}
			ch = buf[(*pos)++];
			switch (ch) {
			case '"':
			case '\\':
			case '/':
				evbuffer_add(evb, &ch, 1);
				break;
			case 'b':
				ch = '\b';
				evbuffer_add(evb, &ch, 1);
				break;
			case 'f':
				ch = '\f';
				evbuffer_add(evb, &ch, 1);
				break;
			case 'n':
				ch = '\n';
				evbuffer_add(evb, &ch, 1);
				break;
			case 'r':
				ch = '\r';
				evbuffer_add(evb, &ch, 1);
				break;
			case 't':
				ch = '\t';
				evbuffer_add(evb, &ch, 1);
				break;
			case 'u':
				if (*pos + 4 > len) {
					evbuffer_free(evb);
					return (-1);
				}
				cp = 0;
				for (i = 0; i < 4; i++) {
					char h = buf[(*pos)++];
					cp <<= 4;
					if (h >= '0' && h <= '9')
						cp |= (unsigned int)(h - '0');
					else if (h >= 'a' && h <= 'f')
						cp |= (unsigned int)(h - 'a' + 10);
					else if (h >= 'A' && h <= 'F')
						cp |= (unsigned int)(h - 'A' + 10);
					else {
						evbuffer_free(evb);
						return (-1);
					}
				}
				if (cp < 0x80) {
					u_char b = (u_char)cp;
					evbuffer_add(evb, &b, 1);
				} else if (cp < 0x800) {
					u_char b[2];
					b[0] = (u_char)(0xc0 | (cp >> 6));
					b[1] = (u_char)(0x80 | (cp & 0x3f));
					evbuffer_add(evb, b, 2);
				} else {
					u_char b[3];
					b[0] = (u_char)(0xe0 | (cp >> 12));
					b[1] = (u_char)(0x80 | ((cp >> 6) & 0x3f));
					b[2] = (u_char)(0x80 | (cp & 0x3f));
					evbuffer_add(evb, b, 3);
				}
				break;
			default:
				evbuffer_free(evb);
				return (-1);
			}
		} else
			evbuffer_add(evb, &ch, 1);
	}

	evbuffer_free(evb);
	return (-1);
}

/* Parse an unsigned 64-bit integer JSON value. */
static int
mux_json_parse_uint(const char *buf, size_t len, size_t *pos, uint64_t *out)
{
	uint64_t	val = 0;
	int		digits = 0;

	while (*pos < len && isdigit((u_char)buf[*pos])) {
		u_int d = (u_int)(buf[*pos] - '0');
		if (val > (UINT64_MAX - d) / 10)
			return (-1);
		val = val * 10 + d;
		(*pos)++;
		digits++;
	}
	if (digits == 0)
		return (-1);
	*out = val;
	return (0);
}

/* Parse a JSON boolean value. */
static int
mux_json_parse_bool(const char *buf, size_t len, size_t *pos, int *out)
{
	if (*pos + 4 <= len && memcmp(buf + *pos, "true", 4) == 0) {
		*pos += 4;
		*out = 1;
		return (0);
	}
	if (*pos + 5 <= len && memcmp(buf + *pos, "false", 5) == 0) {
		*pos += 5;
		*out = 0;
		return (0);
	}
	return (-1);
}

/* Skip an unknown JSON value (bounded recursion for forward compatibility). */
static int
mux_json_skip_value(const char *buf, size_t len, size_t *pos, int depth)
{
	char	*tmp;

	if (depth > 16 || *pos >= len)
		return (-1);

	switch (buf[*pos]) {
	case '"':
		if (mux_json_parse_string(buf, len, pos, &tmp) != 0)
			return (-1);
		free(tmp);
		return (0);
	case 't':
		if (*pos + 4 <= len && memcmp(buf + *pos, "true", 4) == 0) {
			*pos += 4;
			return (0);
		}
		return (-1);
	case 'f':
		if (*pos + 5 <= len && memcmp(buf + *pos, "false", 5) == 0) {
			*pos += 5;
			return (0);
		}
		return (-1);
	case 'n':
		if (*pos + 4 <= len && memcmp(buf + *pos, "null", 4) == 0) {
			*pos += 4;
			return (0);
		}
		return (-1);
	case '{':
		(*pos)++;
		mux_json_skip_ws(buf, len, pos);
		if (*pos < len && buf[*pos] == '}') {
			(*pos)++;
			return (0);
		}
		for (;;) {
			mux_json_skip_ws(buf, len, pos);
			if (mux_json_parse_string(buf, len, pos, &tmp) != 0)
				return (-1);
			free(tmp);
			mux_json_skip_ws(buf, len, pos);
			if (*pos >= len || buf[*pos] != ':')
				return (-1);
			(*pos)++;
			mux_json_skip_ws(buf, len, pos);
			if (mux_json_skip_value(buf, len, pos, depth + 1) != 0)
				return (-1);
			mux_json_skip_ws(buf, len, pos);
			if (*pos >= len)
				return (-1);
			if (buf[*pos] == '}') {
				(*pos)++;
				return (0);
			}
			if (buf[*pos] != ',')
				return (-1);
			(*pos)++;
		}
	case '[':
		(*pos)++;
		mux_json_skip_ws(buf, len, pos);
		if (*pos < len && buf[*pos] == ']') {
			(*pos)++;
			return (0);
		}
		for (;;) {
			mux_json_skip_ws(buf, len, pos);
			if (mux_json_skip_value(buf, len, pos, depth + 1) != 0)
				return (-1);
			mux_json_skip_ws(buf, len, pos);
			if (*pos >= len)
				return (-1);
			if (buf[*pos] == ']') {
				(*pos)++;
				return (0);
			}
			if (buf[*pos] != ',')
				return (-1);
			(*pos)++;
		}
	default:
		if (buf[*pos] == '-' || isdigit((u_char)buf[*pos])) {
			if (buf[*pos] == '-')
				(*pos)++;
			if (*pos >= len || !isdigit((u_char)buf[*pos]))
				return (-1);
			while (*pos < len &&
			    (isdigit((u_char)buf[*pos]) || buf[*pos] == '.' ||
			     buf[*pos] == 'e' || buf[*pos] == 'E' ||
			     buf[*pos] == '+' || buf[*pos] == '-'))
				(*pos)++;
			return (0);
		}
		return (-1);
	}
}

static void
stream_mux_open_args_free(struct stream_mux_open_args *args)
{
	free(args->window_id);
	free(args->term);
	memset(args, 0, sizeof *args);
}

/* Parse JSON payload for OP_OPEN and OP_SWITCH. */
static int
stream_mux_parse_open_json(const char *buf, size_t len,
    struct stream_mux_open_args *out)
{
	size_t		 pos = 0;
	char		*key = NULL, *sval = NULL;
	uint64_t	 uval;
	int		 bval;

	memset(out, 0, sizeof *out);

	mux_json_skip_ws(buf, len, &pos);
	if (pos >= len || buf[pos] != '{')
		return (-1);
	pos++;
	mux_json_skip_ws(buf, len, &pos);
	if (pos < len && buf[pos] == '}') {
		pos++;
		mux_json_skip_ws(buf, len, &pos);
		return (pos == len ? 0 : -1);
	}

	for (;;) {
		mux_json_skip_ws(buf, len, &pos);
		if (mux_json_parse_string(buf, len, &pos, &key) != 0)
			goto fail;
		mux_json_skip_ws(buf, len, &pos);
		if (pos >= len || buf[pos] != ':')
			goto fail;
		pos++;
		mux_json_skip_ws(buf, len, &pos);

		if (strcmp(key, "window_id") == 0) {
			if (mux_json_parse_string(buf, len, &pos, &sval) != 0)
				goto fail;
			free(out->window_id);
			out->window_id = sval;
			sval = NULL;
		} else if (strcmp(key, "term") == 0) {
			if (mux_json_parse_string(buf, len, &pos, &sval) != 0)
				goto fail;
			free(out->term);
			out->term = sval;
			sval = NULL;
		} else if (strcmp(key, "cols") == 0) {
			if (mux_json_parse_uint(buf, len, &pos, &uval) != 0)
				goto fail;
			out->has_cols = 1;
			out->cols = (uval > WINDOW_MAXIMUM) ? WINDOW_MAXIMUM :
			    (u_int)uval;
		} else if (strcmp(key, "rows") == 0) {
			if (mux_json_parse_uint(buf, len, &pos, &uval) != 0)
				goto fail;
			out->has_rows = 1;
			out->rows = (uval > WINDOW_MAXIMUM) ? WINDOW_MAXIMUM :
			    (u_int)uval;
		} else if (strcmp(key, "isolate") == 0) {
			if (mux_json_parse_bool(buf, len, &pos, &bval) != 0)
				goto fail;
			out->isolate = bval;
		} else if (strcmp(key, "no_select") == 0) {
			if (mux_json_parse_bool(buf, len, &pos, &bval) != 0)
				goto fail;
			out->no_select = bval;
		} else if (strcmp(key, "initial_credit") == 0) {
			if (mux_json_parse_uint(buf, len, &pos, &uval) != 0)
				goto fail;
			out->has_initial_credit = 1;
			out->initial_credit = (uval > STREAM_MUX_MAX_CREDIT) ?
			    STREAM_MUX_MAX_CREDIT : (uint32_t)uval;
		} else {
			if (mux_json_skip_value(buf, len, &pos, 0) != 0)
				goto fail;
		}

		free(key);
		key = NULL;

		mux_json_skip_ws(buf, len, &pos);
		if (pos >= len)
			goto fail;
		if (buf[pos] == '}') {
			pos++;
			break;
		}
		if (buf[pos] != ',')
			goto fail;
		pos++;
	}

	mux_json_skip_ws(buf, len, &pos);
	if (pos != len)
		goto fail;
	return (0);

fail:
	free(key);
	free(sval);
	stream_mux_open_args_free(out);
	return (-1);
}

/* Send one binary wire frame over the mux write_event. */
static void
stream_mux_send_frame(struct stream_mux *mux, uint8_t op, uint32_t stream_id,
    const void *payload, uint32_t len)
{
	uint8_t		hdr[STREAM_MUX_HDR_SIZE];
	uint32_t	sid_be, len_be;

	if (mux == NULL || mux->write_event == NULL)
		return;

	sid_be = htonl(stream_id);
	len_be = htonl(len);
	hdr[0] = op;
	memcpy(hdr + 1, &sid_be, sizeof sid_be);
	memcpy(hdr + 5, &len_be, sizeof len_be);

	bufferevent_write(mux->write_event, hdr, sizeof hdr);
	if (len > 0 && payload != NULL)
		bufferevent_write(mux->write_event, payload, len);
	bufferevent_enable(mux->write_event, EV_WRITE);
}

/* Send OP_HELLO handshake immediately after stream-mux connects. */
static void
stream_mux_send_hello(struct stream_mux *mux)
{
	char	*json;

	xasprintf(&json,
	    "{\"v\":1,\"pid\":%ld,\"mux_pid\":%ld,"
	    "\"features\":[\"stream-mux\",\"stream-mux-paced\",\"isolate\","
	    "\"switch\",\"credit\",\"sync-init\"]}",
	    (long)getpid(), (long)mux->host->pid);
	stream_mux_send_frame(mux, STREAM_MUX_OP_HELLO, 0, json,
	    (uint32_t)strlen(json));
	free(json);
}

/* Send OP_OPENED control frame for a stream. */
static void
stream_mux_send_opened(struct stream_mux *mux, uint32_t stream_id,
    struct session *s, struct window *w, const char *client_name)
{
	char	*esc_sess, *esc_cname, *json;

	esc_sess = stream_mux_json_escape(s != NULL ? s->name : "");
	esc_cname = stream_mux_json_escape(client_name != NULL ?
	    client_name : "");
	xasprintf(&json,
	    "{\"session\":\"%s\",\"window_id\":\"@%u\",\"client_name\":\"%s\"}",
	    esc_sess, w->id, esc_cname);
	stream_mux_send_frame(mux, STREAM_MUX_OP_OPENED, stream_id, json,
	    (uint32_t)strlen(json));
	free(json);
	free(esc_sess);
	free(esc_cname);
}

/* Send OP_CLOSED control frame for a stream. */
static void
stream_mux_send_closed(struct stream_mux *mux, uint32_t stream_id, int code,
    const char *reason)
{
	char	*esc_reason, *json;

	esc_reason = stream_mux_json_escape(reason != NULL ? reason : "closed");
	xasprintf(&json, "{\"code\":%d,\"reason\":\"%s\"}", code, esc_reason);
	stream_mux_send_frame(mux, STREAM_MUX_OP_CLOSED, stream_id, json,
	    (uint32_t)strlen(json));
	free(json);
	free(esc_reason);
}

/* Find a virtual client by stream_id on a mux connection. */
static struct client *
stream_mux_find_stream(struct stream_mux *mux, uint32_t stream_id)
{
	struct client	find;

	find.mux_stream_id = stream_id;
	return (RB_FIND(stream_mux_streams, &mux->streams, &find));
}

/* Parse "@N" window ID and resolve the struct window. */
static struct window *
stream_mux_resolve_window(const char *window_id)
{
	const char	*errstr;
	u_int		 id;

	if (window_id == NULL || window_id[0] != '@' || window_id[1] == '\0')
		return (NULL);
	id = strtonum(window_id + 1, 0, UINT_MAX, &errstr);
	if (errstr != NULL)
		return (NULL);
	return (window_find_by_id(id));
}

/*
 * Resolve the home session for window w, preferring a non-pin/non-iso session
 * unless _rk-pin-* / _rk-iso-* is the sole link.
 */
static struct session *
stream_mux_resolve_session(struct window *w, struct winlink **wlp)
{
	struct winlink	*wl, *fallback = NULL;

	TAILQ_FOREACH(wl, &w->winlinks, wentry) {
		if (fallback == NULL)
			fallback = wl;
		if (strncmp(wl->session->name, "_rk-pin-", 8) != 0 &&
		    strncmp(wl->session->name, "_rk-iso-", 8) != 0) {
			if (wlp != NULL)
				*wlp = wl;
			return (wl->session);
		}
	}
	if (fallback != NULL) {
		if (wlp != NULL)
			*wlp = fallback;
		return (fallback->session);
	}
	if (wlp != NULL)
		*wlp = NULL;
	return (NULL);
}

/* Clamp cols/rows to valid tmux geometry bounds. */
static u_int
stream_mux_clamp_dim(u_int val, u_int defval)
{
	if (val == 0)
		return (defval);
	if (val < WINDOW_MINIMUM)
		return (WINDOW_MINIMUM);
	if (val > WINDOW_MAXIMUM)
		return (WINDOW_MAXIMUM);
	return (val);
}

/* Cancel any armed per-client frame pacing timer. */
static void
stream_mux_cancel_flush_timer(struct client *c)
{
	if (event_initialized(&c->mux_flush_timer))
		evtimer_del(&c->mux_flush_timer);
	c->mux_flush_deadline_ms = 0;
}

/* Frame pacing timer callback: flush coalesced output for one virtual client. */
static void
stream_mux_flush_timer_cb(__unused int fd, __unused short events, void *data)
{
	struct client	*c = data;
	uint64_t	 now, since_hold, delay_ms;

	if (c == NULL || (c->flags & CLIENT_DEAD) || c->stream_mux == NULL ||
	    c->stream_mux->closing)
		return;

	c->mux_flush_deadline_ms = 0;

	if (c->tty.out == NULL || EVBUFFER_LENGTH(c->tty.out) == 0 ||
	    c->mux_credit == 0) {
		c->mux_pending_flush = 0;
		c->mux_hold_since_ms = 0;
		c->mux_saw_sync_end = 0;
		return;
	}

	/*
	 * If still inside \e[?2026h...l, hold until the hard 32 ms cap expires
	 * so an unclosed synchronized update can never stall output.
	 */
	if (c->tty.flags & TTY_SYNCING) {
		now = get_timer();
		since_hold = (c->mux_hold_since_ms != 0 &&
		    now >= c->mux_hold_since_ms) ?
		    now - c->mux_hold_since_ms : STREAM_MUX_SYNC_MAX_MS;
		if (since_hold + 1 < STREAM_MUX_SYNC_MAX_MS) {
			delay_ms = STREAM_MUX_SYNC_MAX_MS - since_hold;
			stream_mux_arm_flush_timer(c, now, delay_ms);
			return;
		}
	}

	stream_mux_flush_client_now(c, 1);
}

/* Arm (or tighten) per-client pacing timer for delay_ms milliseconds. */
static void
stream_mux_arm_flush_timer(struct client *c, uint64_t now, uint64_t delay_ms)
{
	struct timeval	tv;
	uint64_t	deadline;

	if (delay_ms < 1)
		delay_ms = 1;
	deadline = now + delay_ms;

	if (!event_initialized(&c->mux_flush_timer))
		evtimer_set(&c->mux_flush_timer, stream_mux_flush_timer_cb, c);
	else if (evtimer_pending(&c->mux_flush_timer, NULL) &&
	    c->mux_flush_deadline_ms != 0 &&
	    c->mux_flush_deadline_ms <= deadline)
		return;

	tv.tv_sec = (time_t)(delay_ms / 1000);
	tv.tv_usec = (suseconds_t)((delay_ms % 1000) * 1000);
	evtimer_add(&c->mux_flush_timer, &tv);
	c->mux_flush_deadline_ms = deadline;
}

/*
 * Drain virtual client tty.out into OP_DATA frames bounded by mux_credit.
 * Pass record_time=1 for normal output (paces bursts at ~60 Hz) and
 * record_time=0 for one-shot initial paints (OP_OPEN / OP_SWITCH) so the very
 * first interactive keystroke immediately after open/switch still flushes with
 * zero added latency.
 */
static void
stream_mux_flush_client_now(struct client *c, int record_time)
{
	struct stream_mux	*mux = c->stream_mux;
	struct evbuffer		*evb = c->tty.out;
	uint8_t			 buf[STREAM_MUX_CHUNK_SIZE];
	size_t			 avail, chunk, sent_bytes = 0;
	int			 n, sent = 0;
	uint64_t		 now;

	c->mux_pending_flush = 0;
	c->mux_output_paused = 0;
	c->mux_saw_sync_end = 0;
	stream_mux_cancel_flush_timer(c);

	if (mux == NULL || mux->closing || mux->write_event == NULL ||
	    evb == NULL) {
		c->mux_hold_since_ms = 0;
		return;
	}

	while (EVBUFFER_LENGTH(evb) > 0 && c->mux_credit > 0) {
		if (EVBUFFER_LENGTH(mux->write_event->output) >=
		    STREAM_MUX_OUT_HIGH) {
			c->mux_pending_flush = 1;
			c->mux_output_paused = 1;
			bufferevent_enable(mux->write_event, EV_WRITE);
			break;
		}
		avail = EVBUFFER_LENGTH(evb);
		chunk = avail;
		if (chunk > STREAM_MUX_CHUNK_SIZE)
			chunk = STREAM_MUX_CHUNK_SIZE;
		if (chunk > c->mux_credit)
			chunk = c->mux_credit;

		n = evbuffer_remove(evb, buf, chunk);
		if (n <= 0)
			break;
		c->mux_credit -= (uint32_t)n;
		stream_mux_send_frame(mux, STREAM_MUX_OP_DATA_OUT,
		    c->mux_stream_id, buf, (uint32_t)n);
		sent = 1;
		sent_bytes += (size_t)n;
	}

	if (sent) {
		if (record_time) {
			now = get_timer();
			c->mux_last_flush_ms = now;
			if (c->mux_imm_window_ms == 0 ||
			    now < c->mux_imm_window_ms ||
			    now - c->mux_imm_window_ms >= STREAM_MUX_FRAME_MS) {
				c->mux_imm_window_ms = now;
				c->mux_imm_bytes =
				    sent_bytes >= STREAM_MUX_IMMEDIATE_MAX ?
				    STREAM_MUX_IMMEDIATE_MAX : sent_bytes;
				c->mux_imm_flushes = 1;
			} else {
				if (sent_bytes >= STREAM_MUX_IMMEDIATE_MAX ||
				    c->mux_imm_bytes >=
				    STREAM_MUX_IMMEDIATE_MAX - sent_bytes)
					c->mux_imm_bytes =
					    STREAM_MUX_IMMEDIATE_MAX;
				else
					c->mux_imm_bytes += sent_bytes;
				if (c->mux_imm_flushes <
				    STREAM_MUX_IMMEDIATE_MAX_FLUSHES)
					c->mux_imm_flushes++;
			}
		} else {
			c->mux_imm_window_ms = 0;
			c->mux_imm_bytes = 0;
			c->mux_imm_flushes = 0;
		}
	}
	if (EVBUFFER_LENGTH(evb) == 0)
		c->mux_hold_since_ms = 0;

	if (c->mux_credit == 0 && EVBUFFER_LENGTH(evb) > 0) {
		c->tty.flags |= TTY_BLOCK;
		c->flags |= CLIENT_ALLREDRAWFLAGS;
	}
}

/*
 * Adaptive 60 Hz frame pacing decision for one virtual client:
 *   - Small interactive output outside TTY_SYNCING flushes immediately while
 *     within the per-16 ms window budget (<= STREAM_MUX_IMMEDIATE_MAX bytes
 *     and < STREAM_MUX_IMMEDIATE_MAX_FLUSHES flushes), so multi-chunk
 *     interactive echoes (e.g. Enter newline + shell/cat echo + next key)
 *     never incur cascading 16 ms timer holds.
 *   - Completed synchronized frames (\e[?2026l) outside an active 16 ms window
 *     flush immediately; rapid >60 Hz sync frames coalesce to 16 ms.
 *   - Larger bursts, in-flight TTY_SYNCING, and writes past the interactive
 *     budget coalesce in tty.out up to STREAM_MUX_CHUNK_SIZE / 16 ms (32 ms
 *     hard cap for unclosed \e[?2026h).
 */
static void
stream_mux_try_flush_client(struct client *c, uint64_t now)
{
	size_t		len, imm_used;
	u_int		imm_flushes;
	uint64_t	since_flush, since_imm, since_hold, delay_ms;
	int		idle_window;

	if (c->stream_mux == NULL || c->stream_mux->closing ||
	    c->tty.out == NULL || c->mux_credit == 0 || c->mux_output_paused)
		return;

	len = EVBUFFER_LENGTH(c->tty.out);
	if (len == 0) {
		c->mux_pending_flush = 0;
		c->mux_hold_since_ms = 0;
		c->mux_saw_sync_end = 0;
		stream_mux_cancel_flush_timer(c);
		return;
	}

	if (c->mux_hold_since_ms == 0)
		c->mux_hold_since_ms = now;

	since_flush = (c->mux_last_flush_ms == 0) ? STREAM_MUX_FRAME_MS :
	    (now >= c->mux_last_flush_ms ? now - c->mux_last_flush_ms : 0);
	since_imm = (c->mux_imm_window_ms == 0) ? STREAM_MUX_FRAME_MS :
	    (now >= c->mux_imm_window_ms ? now - c->mux_imm_window_ms : 0);
	since_hold = (now >= c->mux_hold_since_ms) ?
	    now - c->mux_hold_since_ms : 0;
	idle_window = (since_flush >= STREAM_MUX_FRAME_MS);
	if (since_imm >= STREAM_MUX_FRAME_MS) {
		imm_used = 0;
		imm_flushes = 0;
	} else {
		imm_used = c->mux_imm_bytes;
		imm_flushes = c->mux_imm_flushes;
	}

	if (c->tty.flags & TTY_SYNCING) {
		if (since_hold >= STREAM_MUX_SYNC_MAX_MS ||
		    len >= STREAM_MUX_MAX_SYNC_HOLD) {
			stream_mux_flush_client_now(c, 1);
			return;
		}
		delay_ms = STREAM_MUX_SYNC_MAX_MS - since_hold;
		stream_mux_arm_flush_timer(c, now, delay_ms);
		return;
	}

	if (len >= STREAM_MUX_CHUNK_SIZE) {
		stream_mux_flush_client_now(c, 1);
		return;
	}

	if (len <= STREAM_MUX_IMMEDIATE_MAX &&
	    imm_flushes < STREAM_MUX_IMMEDIATE_MAX_FLUSHES &&
	    imm_used <= STREAM_MUX_IMMEDIATE_MAX - len) {
		stream_mux_flush_client_now(c, 1);
		return;
	}

	if (c->mux_saw_sync_end && idle_window) {
		stream_mux_flush_client_now(c, 1);
		return;
	}

	if (!idle_window) {
		delay_ms = STREAM_MUX_FRAME_MS - since_flush;
	} else if (since_hold >= STREAM_MUX_FRAME_MS) {
		stream_mux_flush_client_now(c, 1);
		return;
	} else {
		delay_ms = STREAM_MUX_FRAME_MS - since_hold;
	}
	stream_mux_arm_flush_timer(c, now, delay_ms);
}

/* Called from tty_add() whenever output is queued for a virtual client. */
void
stream_mux_schedule_flush(struct client *c)
{
	if (c == NULL || c->stream_mux == NULL || c->tty.out == NULL)
		return;
	c->mux_pending_flush = 1;

	/*
	 * Flush full chunks immediately outside synchronized redraws so
	 * flooding panes hit credit exhaustion and TTY_BLOCK without growing
	 * tty.out unboundedly within a single event-loop tick.
	 */
	if (!(c->tty.flags & TTY_SYNCING) &&
	    EVBUFFER_LENGTH(c->tty.out) >= STREAM_MUX_CHUNK_SIZE)
		stream_mux_flush_client_now(c, 1);
}

/* Called from tty_sync_end() when \e[?2026l closes a synchronized update. */
void
stream_mux_sync_ended(struct client *c)
{
	if (c == NULL || c->stream_mux == NULL)
		return;
	c->mux_saw_sync_end = 1;
	c->mux_pending_flush = 1;
}

/* Return non-zero if c already has a flush timer or write-drain wake armed. */
int
stream_mux_flush_pending(struct client *c)
{
	if (c == NULL || c->stream_mux == NULL)
		return (0);
	if (c->mux_output_paused)
		return (1);
	if (event_initialized(&c->mux_flush_timer) &&
	    evtimer_pending(&c->mux_flush_timer, NULL))
		return (1);
	return (0);
}

/* Evaluate pacing and flush ready virtual clients across all mux connections. */
void
stream_mux_flush_all(void)
{
	struct stream_mux	*mux;
	struct client		*c;
	uint64_t		 now = 0;

	TAILQ_FOREACH(mux, &stream_mux_list, entry) {
		if (mux->closing)
			continue;
		RB_FOREACH(c, stream_mux_streams, &mux->streams) {
			if (c->tty.out == NULL || c->mux_output_paused)
				continue;
			if (c->mux_pending_flush ||
			    (EVBUFFER_LENGTH(c->tty.out) > 0 &&
			     c->mux_credit > 0)) {
				if (now == 0)
					now = get_timer();
				stream_mux_try_flush_client(c, now);
			}
		}
	}
}

/* Close and destroy a virtual client, optionally emitting OP_CLOSED. */
void
stream_mux_close_client(struct client *c, int code, const char *reason)
{
	struct stream_mux	*mux;
	uint32_t		 sid;

	if (c == NULL || (c->flags & CLIENT_DEAD))
		return;

	stream_mux_cancel_flush_timer(c);
	c->mux_pending_flush = 0;
	c->mux_output_paused = 0;
	c->mux_hold_since_ms = 0;
	c->mux_saw_sync_end = 0;

	mux = c->stream_mux;
	sid = c->mux_stream_id;

	if (mux != NULL) {
		RB_REMOVE(stream_mux_streams, &mux->streams, c);
		c->stream_mux = NULL;
		if (!mux->closing && code > 0)
			stream_mux_send_closed(mux, sid, code, reason);
	}
	c->mux_pinned_window = NULL;

	server_client_lost(c);
}

/* Detach virtual client from mux RB-tree when server_client_lost runs. */
void
stream_mux_client_lost(struct client *c)
{
	struct stream_mux	*mux = c->stream_mux;

	stream_mux_cancel_flush_timer(c);
	c->mux_pending_flush = 0;
	c->mux_output_paused = 0;
	c->mux_hold_since_ms = 0;
	c->mux_saw_sync_end = 0;

	if (mux != NULL) {
		RB_REMOVE(stream_mux_streams, &mux->streams, c);
		c->stream_mux = NULL;
	}
	c->mux_pinned_window = NULL;
}

/* Notify stream-mux when a window is being killed. */
void
stream_mux_window_killed(struct window *w)
{
	struct client	*c, *c1;

	TAILQ_FOREACH_SAFE(c, &clients, entry, c1) {
		if ((c->flags & CLIENT_STREAM_MUX) &&
		    c->mux_pinned_window == w)
			stream_mux_close_client(c, STREAM_MUX_CLOSE_NORMAL,
			    "window closed");
	}
}

/* Handle OP_OPEN. */
static void
stream_mux_handle_open(struct stream_mux *mux, uint32_t stream_id,
    const char *payload, uint32_t len)
{
	struct stream_mux_open_args	 args;
	struct window			*w, *actual_w;
	struct winlink			*wl = NULL;
	struct session			*s;
	struct client			*c, *existing;
	char				*name = NULL, *cause = NULL;
	char				**caps = NULL;
	u_int				 ncaps = 0, cols, rows;
	uint32_t			 credit;
	const char			*term;

	if (stream_id == 0)
		return;

	if (stream_mux_parse_open_json(payload, len, &args) != 0) {
		stream_mux_send_closed(mux, stream_id,
		    STREAM_MUX_CLOSE_ATTACH_FAILED, "invalid open payload");
		return;
	}

	w = stream_mux_resolve_window(args.window_id);
	if (w == NULL || w->active == NULL || TAILQ_EMPTY(&w->winlinks)) {
		stream_mux_open_args_free(&args);
		stream_mux_send_closed(mux, stream_id,
		    STREAM_MUX_CLOSE_NOT_FOUND, "window not found");
		return;
	}

	s = stream_mux_resolve_session(w, &wl);
	if (s == NULL || wl == NULL) {
		stream_mux_open_args_free(&args);
		stream_mux_send_closed(mux, stream_id,
		    STREAM_MUX_CLOSE_NOT_FOUND, "session not found");
		return;
	}

	/* Replace any existing stream with the same stream_id cleanly. */
	existing = stream_mux_find_stream(mux, stream_id);
	if (existing != NULL) {
		RB_REMOVE(stream_mux_streams, &mux->streams, existing);
		existing->stream_mux = NULL;
		existing->mux_pinned_window = NULL;
		server_client_lost(existing);
	}

	cols = stream_mux_clamp_dim(args.has_cols ? args.cols : 80, 80);
	rows = stream_mux_clamp_dim(args.has_rows ? args.rows : 24, 24);
	credit = args.has_initial_credit ? args.initial_credit :
	    STREAM_MUX_DEFAULT_CREDIT;
	term = (args.term != NULL && *args.term != '\0') ? args.term :
	    "xterm-256color";

	xasprintf(&name, "mux-%ld-%u", (long)mux->host->pid, stream_id);
	c = server_client_create_virtual(name, mux->host->pid, mux->host->cwd);
	free(name);
	c->term_name = xstrdup(term);
	c->mux_credit = credit;

	stream_mux_get_caps(term, &caps, &ncaps);
	if (tty_open_virtual(&c->tty, c, cols, rows, caps, ncaps,
	    &cause) != 0) {
		log_debug("stream-mux: tty_open_virtual failed: %s",
		    cause != NULL ? cause : "unknown");
		free(cause);
		server_client_lost(c);
		stream_mux_open_args_free(&args);
		stream_mux_send_closed(mux, stream_id,
		    STREAM_MUX_CLOSE_ATTACH_FAILED, "failed to open virtual tty");
		return;
	}

	c->stream_mux = mux;
	c->mux_stream_id = stream_id;
	RB_INSERT(stream_mux_streams, &mux->streams, c);

	if (args.isolate)
		c->mux_pinned_window = w;
	else {
		c->mux_pinned_window = NULL;
		if (!args.no_select && s->curw != wl)
			session_select(s, wl->idx);
	}

	c->session = s;
	actual_w = server_client_window(c);
	if (actual_w == NULL)
		actual_w = w;
	actual_w->latest = c;
	server_client_set_key_table(c, NULL);

	/*
	 * Recalculate sizes lazily across the server and immediately apply
	 * any size change to actual_w only, avoiding forced full redraws and
	 * %layout-change storms on unchanged sibling windows.
	 */
	recalculate_sizes();
	if (actual_w->flags & WINDOW_RESIZE)
		resize_window(actual_w, actual_w->new_sx, actual_w->new_sy,
		    actual_w->new_xpixel, actual_w->new_ypixel);
	window_update_focus(actual_w);
	session_update_activity(s, NULL);
	session_theme_changed(s);
	gettimeofday(&s->last_attached_time, NULL);
	if (wl != NULL)
		wl->flags &= ~WINLINK_ALERTFLAGS;
	alerts_check_session(s);
	tty_update_client_offset(c);
	status_timer_start(c);
	server_update_socket();

	/* Discard any incidental writes accumulated before OP_OPENED. */
	stream_mux_cancel_flush_timer(c);
	c->mux_pending_flush = 0;
	c->mux_output_paused = 0;
	c->mux_hold_since_ms = 0;
	c->mux_saw_sync_end = 0;
	c->mux_last_flush_ms = 0;
	c->mux_imm_window_ms = 0;
	c->mux_imm_bytes = 0;
	c->mux_imm_flushes = 0;
	if (EVBUFFER_LENGTH(c->tty.out) > 0)
		evbuffer_drain(c->tty.out, EVBUFFER_LENGTH(c->tty.out));
	c->tty.flags &= ~TTY_SYNCING;

	/* Enqueue OP_OPENED strictly ahead of any OP_DATA. */
	stream_mux_send_opened(mux, stream_id, s, actual_w, c->name);

	if (c->mux_credit == 0) {
		c->tty.flags |= TTY_BLOCK;
		c->mux_need_initial_paint = 1;
		c->flags |= CLIENT_ALLREDRAWFLAGS;
	} else {
		c->tty.flags &= ~TTY_BLOCK;
		c->tty.discarded = 0;
		c->mux_need_initial_paint = 0;
		server_client_redraw_now(c);
		stream_mux_flush_client_now(c, 0);
	}

	events_fire_client("client-attached", c);
	stream_mux_open_args_free(&args);
}

/* Handle OP_SWITCH (same-session or cross-session in-place retarget). */
static void
stream_mux_handle_switch(struct stream_mux *mux, uint32_t stream_id,
    const char *payload, uint32_t len)
{
	struct stream_mux_open_args	 args;
	struct client			*c;
	struct window			*w, *old_w, *actual_w;
	struct winlink			*wl = NULL;
	struct session			*s, *old_s;
	u_int				 cols, rows;

	if (stream_id == 0)
		return;

	c = stream_mux_find_stream(mux, stream_id);
	if (c == NULL) {
		stream_mux_send_closed(mux, stream_id,
		    STREAM_MUX_CLOSE_NOT_FOUND, "stream not found");
		return;
	}

	if (stream_mux_parse_open_json(payload, len, &args) != 0) {
		stream_mux_close_client(c, STREAM_MUX_CLOSE_ATTACH_FAILED,
		    "invalid switch payload");
		return;
	}

	w = stream_mux_resolve_window(args.window_id);
	if (w == NULL || w->active == NULL || TAILQ_EMPTY(&w->winlinks)) {
		stream_mux_open_args_free(&args);
		stream_mux_close_client(c, STREAM_MUX_CLOSE_NOT_FOUND,
		    "window not found");
		return;
	}

	s = stream_mux_resolve_session(w, &wl);
	if (s == NULL || wl == NULL) {
		stream_mux_open_args_free(&args);
		stream_mux_close_client(c, STREAM_MUX_CLOSE_NOT_FOUND,
		    "session not found");
		return;
	}

	/* Reset any queued output and overlay state from the previous window. */
	server_client_clear_overlay(c);
	stream_mux_cancel_flush_timer(c);
	c->mux_pending_flush = 0;
	c->mux_output_paused = 0;
	c->mux_hold_since_ms = 0;
	c->mux_saw_sync_end = 0;
	c->mux_last_flush_ms = 0;
	c->mux_imm_window_ms = 0;
	c->mux_imm_bytes = 0;
	c->mux_imm_flushes = 0;
	if (EVBUFFER_LENGTH(c->tty.out) > 0)
		evbuffer_drain(c->tty.out, EVBUFFER_LENGTH(c->tty.out));
	c->tty.flags &= ~TTY_SYNCING;
	c->redraw = 0;

	if (args.has_cols || args.has_rows) {
		cols = stream_mux_clamp_dim(args.has_cols ? args.cols :
		    c->tty.sx, c->tty.sx);
		rows = stream_mux_clamp_dim(args.has_rows ? args.rows :
		    c->tty.sy, c->tty.sy);
		tty_set_size(&c->tty, cols, rows, 0, 0);
	}

	old_s = c->session;
	old_w = server_client_window(c);

	if (args.isolate)
		c->mux_pinned_window = w;
	else {
		c->mux_pinned_window = NULL;
		if (!args.no_select && s->curw != wl)
			session_select(s, wl->idx);
	}

	if (c->session != s) {
		c->last_session = old_s;
		c->session = s;
		server_client_set_key_table(c, NULL);
	}

	actual_w = server_client_window(c);
	if (actual_w == NULL)
		actual_w = w;

	/* Hand off old_w->latest if c switched away from old_w. */
	if (old_w != NULL && old_w != actual_w && old_w->latest == c) {
		struct client *loop, *found = NULL;

		old_w->latest = NULL;
		TAILQ_FOREACH(loop, &clients, entry) {
			if (loop == c || loop->session == NULL ||
			    server_client_window(loop) != old_w)
				continue;
			if (found == NULL || timercmp(&loop->activity_time,
			    &found->activity_time, >))
				found = loop;
		}
		old_w->latest = found;
	}
	actual_w->latest = c;

	redraw_free_scene(c->redraw_scene);
	c->redraw_scene = NULL;

	recalculate_sizes();
	if (actual_w->flags & WINDOW_RESIZE)
		resize_window(actual_w, actual_w->new_sx, actual_w->new_sy,
		    actual_w->new_xpixel, actual_w->new_ypixel);
	if (old_s != s)
		status_timer_start(c);
	if (old_w != NULL && old_w != actual_w)
		window_update_focus(old_w);
	window_update_focus(actual_w);
	session_update_activity(s, NULL);
	session_theme_changed(s);
	gettimeofday(&s->last_attached_time, NULL);
	if (wl != NULL)
		wl->flags &= ~WINLINK_ALERTFLAGS;
	alerts_check_session(s);
	tty_update_client_offset(c);
	server_check_unattached();
	server_update_socket();

	/* Discard any incidental writes accumulated before OP_OPENED. */
	stream_mux_cancel_flush_timer(c);
	c->mux_pending_flush = 0;
	c->mux_output_paused = 0;
	c->mux_hold_since_ms = 0;
	c->mux_saw_sync_end = 0;
	c->mux_last_flush_ms = 0;
	c->mux_imm_window_ms = 0;
	c->mux_imm_bytes = 0;
	c->mux_imm_flushes = 0;
	if (EVBUFFER_LENGTH(c->tty.out) > 0)
		evbuffer_drain(c->tty.out, EVBUFFER_LENGTH(c->tty.out));
	c->tty.flags &= ~TTY_SYNCING;

	/* Enqueue OP_OPENED strictly ahead of new window's first OP_DATA. */
	stream_mux_send_opened(mux, stream_id, s, actual_w, c->name);

	if (c->mux_credit == 0) {
		c->tty.flags |= TTY_BLOCK;
		c->mux_need_initial_paint = 1;
		c->flags |= CLIENT_ALLREDRAWFLAGS;
	} else {
		c->tty.flags &= ~TTY_BLOCK;
		c->tty.discarded = 0;
		c->mux_need_initial_paint = 0;
		server_client_redraw_now(c);
		stream_mux_flush_client_now(c, 0);
	}

	stream_mux_open_args_free(&args);
}

/* Handle OP_DATA (client input -> virtual client tty.in). */
static void
stream_mux_handle_data(struct stream_mux *mux, uint32_t stream_id,
    const char *payload, uint32_t len)
{
	struct client	*c;

	if (stream_id == 0 || len == 0)
		return;
	c = stream_mux_find_stream(mux, stream_id);
	if (c == NULL || c->tty.in == NULL)
		return;

	evbuffer_add(c->tty.in, payload, len);
	while (tty_keys_next(&c->tty))
		;
}

/* Handle OP_RESIZE ([u16 BE cols][u16 BE rows]). */
static void
stream_mux_handle_resize(struct stream_mux *mux, uint32_t stream_id,
    const u_char *payload, uint32_t len)
{
	struct client	*c;
	struct window	*w;
	u_int		 cols, rows, old_sx, old_sy;

	if (stream_id == 0 || len != 4)
		return;
	c = stream_mux_find_stream(mux, stream_id);
	if (c == NULL)
		return;

	cols = ((u_int)payload[0] << 8) | (u_int)payload[1];
	rows = ((u_int)payload[2] << 8) | (u_int)payload[3];
	cols = stream_mux_clamp_dim(cols, c->tty.sx);
	rows = stream_mux_clamp_dim(rows, c->tty.sy);

	old_sx = c->tty.sx;
	old_sy = c->tty.sy;

	server_client_mux_update_latest(c);
	tty_set_size(&c->tty, cols, rows, 0, 0);
	tty_invalidate(&c->tty);
	recalculate_sizes();
	w = server_client_window(c);
	if (w != NULL && (w->flags & WINDOW_RESIZE))
		resize_window(w, w->new_sx, w->new_sy, w->new_xpixel,
		    w->new_ypixel);
	if (c->overlay_resize == NULL)
		server_client_clear_overlay(c);
	else
		c->overlay_resize(c, c->overlay_data);
	tty_update_client_offset(c);
	server_redraw_client(c);
	server_client_mux_resized(c, old_sx, old_sy);

	/* Flush any paced pre-resize bytes so the resized redraw runs immediately. */
	if (c->tty.out != NULL && EVBUFFER_LENGTH(c->tty.out) > 0 &&
	    c->mux_credit > 0 && !(c->tty.flags & TTY_SYNCING))
		stream_mux_flush_client_now(c, 1);
}

/* Handle OP_CLOSE (idempotent). */
static void
stream_mux_handle_close(struct stream_mux *mux, uint32_t stream_id)
{
	struct client	*c;

	if (stream_id == 0)
		return;
	c = stream_mux_find_stream(mux, stream_id);
	if (c == NULL)
		return;

	stream_mux_close_client(c, STREAM_MUX_CLOSE_NORMAL, "closed");
}

/* Handle OP_CREDIT ([u32 BE add_bytes]). */
static void
stream_mux_handle_credit(struct stream_mux *mux, uint32_t stream_id,
    const u_char *payload, uint32_t len)
{
	struct client	*c;
	uint32_t	 add_be, add_bytes;

	if (stream_id == 0 || len != 4)
		return;
	c = stream_mux_find_stream(mux, stream_id);
	if (c == NULL)
		return;

	memcpy(&add_be, payload, sizeof add_be);
	add_bytes = ntohl(add_be);
	if (add_bytes == 0)
		return;

	if (add_bytes >= STREAM_MUX_MAX_CREDIT ||
	    c->mux_credit >= STREAM_MUX_MAX_CREDIT - add_bytes)
		c->mux_credit = STREAM_MUX_MAX_CREDIT;
	else
		c->mux_credit += add_bytes;

	if (c->mux_need_initial_paint) {
		c->mux_need_initial_paint = 0;
		c->tty.flags &= ~TTY_BLOCK;
		c->tty.discarded = 0;
		c->mux_last_flush_ms = 0;
		c->mux_imm_window_ms = 0;
		c->mux_imm_bytes = 0;
		c->mux_imm_flushes = 0;
		server_client_redraw_now(c);
		stream_mux_flush_client_now(c, 0);
		return;
	}

	if (EVBUFFER_LENGTH(c->tty.out) > 0)
		stream_mux_flush_client_now(c, 1);

	if (c->mux_credit > 0 && (c->tty.flags & TTY_BLOCK)) {
		c->tty.flags &= ~TTY_BLOCK;
		if (c->tty.discarded > 0 || (c->flags & CLIENT_ALLREDRAWFLAGS)) {
			c->tty.discarded = 0;
			tty_invalidate(&c->tty);
			c->flags |= CLIENT_ALLREDRAWFLAGS;
		}
	}
}

/* Handle OP_PING -> echo OP_PONG. */
static void
stream_mux_handle_ping(struct stream_mux *mux, uint32_t stream_id,
    const void *payload, uint32_t len)
{
	if (stream_id != 0 || len > STREAM_MUX_MAX_PING)
		return;
	stream_mux_send_frame(mux, STREAM_MUX_OP_PONG, 0, payload, len);
}

/* Process all complete frames currently buffered on mux->read_event. */
static void
stream_mux_process_input(struct stream_mux *mux)
{
	struct evbuffer	*evb;
	uint8_t		 hdr[STREAM_MUX_HDR_SIZE];
	uint8_t		 op;
	uint32_t	 sid_be, len_be, stream_id, payload_len;
	char		*payload;

	if (mux == NULL || mux->closing || mux->read_event == NULL)
		return;

	evb = mux->read_event->input;
	while (!mux->closing && EVBUFFER_LENGTH(evb) >= STREAM_MUX_HDR_SIZE) {
		evbuffer_copyout(evb, hdr, sizeof hdr);
		op = hdr[0];
		memcpy(&sid_be, hdr + 1, sizeof sid_be);
		memcpy(&len_be, hdr + 5, sizeof len_be);
		stream_id = ntohl(sid_be);
		payload_len = ntohl(len_be);

		if (payload_len > STREAM_MUX_MAX_PAYLOAD) {
			log_debug("stream-mux: frame exceeds 1 MiB (%u), "
			    "closing", payload_len);
			mux->host->retval = 1;
			mux->host->exit_type = CLIENT_EXIT_RETURN;
			mux->host->flags |= CLIENT_EXIT;
			stream_mux_stop(mux->host);
			return;
		}

		if (EVBUFFER_LENGTH(evb) < STREAM_MUX_HDR_SIZE + payload_len)
			break;

		evbuffer_drain(evb, STREAM_MUX_HDR_SIZE);
		if (payload_len > 0) {
			payload = xmalloc(payload_len);
			evbuffer_remove(evb, payload, payload_len);
		} else
			payload = NULL;

		switch (op) {
		case STREAM_MUX_OP_OPEN:
			stream_mux_handle_open(mux, stream_id,
			    payload != NULL ? payload : "", payload_len);
			break;
		case STREAM_MUX_OP_SWITCH:
			stream_mux_handle_switch(mux, stream_id,
			    payload != NULL ? payload : "", payload_len);
			break;
		case STREAM_MUX_OP_DATA_IN:
			stream_mux_handle_data(mux, stream_id, payload,
			    payload_len);
			break;
		case STREAM_MUX_OP_RESIZE:
			stream_mux_handle_resize(mux, stream_id,
			    (const u_char *)payload, payload_len);
			break;
		case STREAM_MUX_OP_CLOSE:
			stream_mux_handle_close(mux, stream_id);
			break;
		case STREAM_MUX_OP_CREDIT:
			stream_mux_handle_credit(mux, stream_id,
			    (const u_char *)payload, payload_len);
			break;
		case STREAM_MUX_OP_PING:
			stream_mux_handle_ping(mux, stream_id, payload,
			    payload_len);
			break;
		default:
			log_debug("stream-mux: unknown opcode 0x%02x", op);
			break;
		}
		free(payload);
	}
}

/* Read callback on mux stdin pipe. */
static void
stream_mux_read_cb(__unused struct bufferevent *bufev, void *data)
{
	struct stream_mux	*mux = data;

	stream_mux_process_input(mux);
}

/* Write callback on mux stdout pipe (drained below watermark). */
static void
stream_mux_write_cb(__unused struct bufferevent *bufev, void *data)
{
	struct stream_mux	*mux = data;
	struct client		*c;
	int			 any_paused = 0;

	if (mux->closing)
		return;

	RB_FOREACH(c, stream_mux_streams, &mux->streams) {
		if (c->mux_output_paused && c->mux_credit > 0 &&
		    c->tty.out != NULL && EVBUFFER_LENGTH(c->tty.out) > 0)
			stream_mux_flush_client_now(c, 1);
		if (c->mux_output_paused)
			any_paused = 1;
	}

	if (mux->write_event != NULL &&
	    EVBUFFER_LENGTH(mux->write_event->output) == 0 && !any_paused)
		bufferevent_disable(mux->write_event, EV_WRITE);
}

/* Tear down all virtual clients belonging to this mux connection. */
static void
stream_mux_teardown_all(struct stream_mux *mux, int send_closed,
    const char *reason)
{
	struct client	*c, *c1;

	RB_FOREACH_SAFE(c, stream_mux_streams, &mux->streams, c1) {
		uint32_t sid = c->mux_stream_id;

		stream_mux_cancel_flush_timer(c);
		RB_REMOVE(stream_mux_streams, &mux->streams, c);
		c->stream_mux = NULL;
		c->mux_pinned_window = NULL;
		if (send_closed && mux->write_event != NULL)
			stream_mux_send_closed(mux, sid,
			    STREAM_MUX_CLOSE_NORMAL, reason);
		server_client_lost(c);
	}
}

/* Best-effort non-blocking flush of queued mux output bytes before close. */
static void
stream_mux_flush_best_effort(struct stream_mux *mux, int out_fd)
{
	struct evbuffer		*evb;
	struct evbuffer_iovec	 iov[16];
	int			 nvec, i;
	ssize_t			 nw;

	if (mux == NULL || mux->write_event == NULL || out_fd == -1)
		return;
	evb = mux->write_event->output;
	if (EVBUFFER_LENGTH(evb) == 0)
		return;
	nvec = evbuffer_peek(evb, -1, NULL, iov, nitems(iov));
	for (i = 0; i < nvec; i++) {
		nw = write(out_fd, iov[i].iov_base, iov[i].iov_len);
		if (nw <= 0 || (size_t)nw < iov[i].iov_len)
			break;
	}
}

/* Error / EOF callback on mux stdin or stdout pipe. */
static void
stream_mux_error_cb(struct bufferevent *bufev, short what, void *data)
{
	struct stream_mux	*mux = data;
	struct client		*host = mux->host;

	if (mux->closing)
		return;

	/* Process any complete frames buffered ahead of stdin EOF. */
	if (bufev == mux->read_event && (what & EVBUFFER_EOF))
		stream_mux_process_input(mux);

	if (host->stream_mux == NULL)
		return;

	/* Best-effort flush of any queued replies (e.g. OP_PONG/OP_CLOSED). */
	stream_mux_flush_best_effort(mux, host->out_fd);

	stream_mux_stop(host);

	if (host->out_fd != -1) {
		close(host->out_fd);
		host->out_fd = -1;
	}
	if (host->fd != -1) {
		close(host->fd);
		host->fd = -1;
	}

	host->retval = 0;
	host->exit_type = CLIENT_EXIT_RETURN;
	host->flags |= CLIENT_EXIT;
}

/* Start stream-mux on host client's stdin/stdout fds. */
void
stream_mux_start(struct client *c)
{
	struct stream_mux	*mux;

	if (c->stream_mux != NULL)
		return;

	setblocking(c->fd, 0);
	setblocking(c->out_fd, 0);

	mux = xcalloc(1, sizeof *mux);
	mux->host = c;
	RB_INIT(&mux->streams);
	c->stream_mux = mux;
	TAILQ_INSERT_TAIL(&stream_mux_list, mux, entry);

	mux->read_event = bufferevent_new(c->fd, stream_mux_read_cb, NULL,
	    stream_mux_error_cb, mux);
	if (mux->read_event == NULL)
		fatalx("out of memory");

	mux->write_event = bufferevent_new(c->out_fd, NULL, stream_mux_write_cb,
	    stream_mux_error_cb, mux);
	if (mux->write_event == NULL)
		fatalx("out of memory");

	bufferevent_setwatermark(mux->write_event, EV_WRITE, STREAM_MUX_OUT_LOW,
	    0);
	bufferevent_enable(mux->read_event, EV_READ);

	stream_mux_send_hello(mux);
}

/* Stop stream-mux and tear down all virtual clients immediately. */
void
stream_mux_stop(struct client *c)
{
	struct stream_mux	*mux;

	if (c == NULL || (mux = c->stream_mux) == NULL)
		return;

	mux->closing = 1;
	c->stream_mux = NULL;
	TAILQ_REMOVE(&stream_mux_list, mux, entry);

	stream_mux_teardown_all(mux, 0, NULL);

	if (mux->write_event != NULL)
		bufferevent_free(mux->write_event);
	if (mux->read_event != NULL)
		bufferevent_free(mux->read_event);
	free(mux);

	if (TAILQ_EMPTY(&stream_mux_list))
		stream_mux_free_caps_cache();
}

/*
 * Graceful server shutdown (kill-server): best-effort OP_CLOSED for active
 * virtual clients, flush stdout, close pipes, and tear down cleanly without
 * hanging server exit.
 */
void
stream_mux_shutdown(struct client *c)
{
	struct stream_mux	*mux;

	if (c == NULL || (mux = c->stream_mux) == NULL)
		return;

	mux->closing = 1;
	c->stream_mux = NULL;
	TAILQ_REMOVE(&stream_mux_list, mux, entry);

	stream_mux_teardown_all(mux, 1, "server exiting");
	stream_mux_flush_best_effort(mux, c->out_fd);

	if (mux->write_event != NULL)
		bufferevent_free(mux->write_event);
	if (mux->read_event != NULL)
		bufferevent_free(mux->read_event);
	free(mux);

	if (c->out_fd != -1) {
		close(c->out_fd);
		c->out_fd = -1;
	}
	if (c->fd != -1) {
		close(c->fd);
		c->fd = -1;
	}

	if (TAILQ_EMPTY(&stream_mux_list))
		stream_mux_free_caps_cache();
}

/* Shut down all active stream-mux host connections cleanly on server exit. */
void
stream_mux_shutdown_all(void)
{
	struct stream_mux	*mux, *mux1;

	TAILQ_FOREACH_SAFE(mux, &stream_mux_list, entry, mux1)
		stream_mux_shutdown(mux->host);
}

/* Execute the `stream-mux` command on an already-connected client. */
static enum cmd_retval
cmd_stream_mux_exec(__unused struct cmd *self, struct cmdq_item *item)
{
	struct client	*c = cmdq_get_client(item);

	if (c == NULL || c->fd == -1 || c->out_fd == -1) {
		cmdq_error(item, "stream-mux requires client stdin and stdout");
		return (CMD_RETURN_ERROR);
	}

	c->flags |= CLIENT_STREAM_MUX_HOST|CLIENT_ATTACHED;
	stream_mux_start(c);
	return (CMD_RETURN_NORMAL);
}
