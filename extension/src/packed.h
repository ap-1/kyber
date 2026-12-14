/*
 * Row keys packed, included by keys.h (the plugin's read sets) and delta.c (the rows a result holds).
 *
 * A key's text, as the observer and compute_key write it, is each key column's binary form in hex
 * after its length: `8:0000002a`. Packed, each part is its length in a byte and then its bytes, half
 * the size. Equal texts pack equal and different texts differently, so packed keys compare as their
 * texts did, and a packed key writes back the text it came from.
 */
#ifndef KYBER_PACKED_H
#define KYBER_PACKED_H

#include "common/hashfn.h"

/* A key's packed length, at most: a text shorter than KYBER_KEY_SIZE packs shorter. */
#define PACKED_MAX KYBER_KEY_SIZE

typedef struct PackedKey
{
	uint32		hash;			/* keys.h's, for its dictionaries */
	int			len;
	int			nparts;
	uint8		shape[INDEX_MAX_KEYS];	/* each part's length */
	int			rawlen;			/* its parts' bytes, without their lengths */
	unsigned char bytes[PACKED_MAX];
} PackedKey;

/* Each hex digit's value plus one; 0 for any other byte, as an uppercase digit, which a canonical text never holds. */
static const uint8 hex_digit[256] = {
	['0'] = 1,['1'] = 2,['2'] = 3,['3'] = 4,['4'] = 5,['5'] = 6,['6'] = 7,['7'] = 8,['8'] = 9,['9'] = 10,
	['a'] = 11,['b'] = 12,['c'] = 13,['d'] = 14,['e'] = 15,['f'] = 16
};

/* A packed key's shape: its parts' lengths. */
static inline void
packed_shape(PackedKey *k)
{
	int			i = 0;

	k->nparts = 0;
	k->rawlen = 0;
	while (i < k->len)
	{
		uint8		part = k->bytes[i];

		k->shape[k->nparts++] = part;
		k->rawlen += part;
		i += 1 + part;
	}
}

/*
 * Packs a key's text, `<length>:<hex>` for each column, the length in decimal without leading zeros
 * and the hex in lowercase, as kyber_append_key_part writes them, leaving its hash unset. False for a
 * text in any other form (a group's NULL part among them), of more parts than a key has columns, or
 * of KYBER_KEY_SIZE or longer.
 */
static inline bool
pack_key_text(const char *text, size_t textlen, PackedKey *k)
{
	const char *p = text;
	const char *end = text + textlen;
	int			len = 0;
	int			parts = 0;

	if (textlen >= KYBER_KEY_SIZE)
		return false;
	while (p < end)
	{
		const char *digits = p;
		size_t		n = 0;
		size_t		i;

		while (p < end && *p >= '0' && *p <= '9' && p - digits < 4)
			n = n * 10 + (*p++ - '0');
		if (p == digits || p == end || *p != ':' || (*digits == '0' && p - digits > 1) ||
			n % 2 != 0 || n / 2 > PG_UINT8_MAX || (size_t) (end - p - 1) < n || parts == INDEX_MAX_KEYS)
			return false;
		p++;
		k->bytes[len++] = (unsigned char) (n / 2);
		for (i = 0; i < n; i += 2)
		{
			uint8		hi = hex_digit[(unsigned char) p[i]];
			uint8		lo = hex_digit[(unsigned char) p[i + 1]];

			if (!hi || !lo)
				return false;
			k->bytes[len++] = (unsigned char) (((hi - 1) << 4) | (lo - 1));
		}
		p += n;
		parts++;
	}
	if (parts == 0)
		return false;
	k->len = len;
	packed_shape(k);
	return true;
}

/* A packed key's parts' bytes, without their lengths, into out. */
static inline void
packed_raw(const PackedKey *k, unsigned char *out)
{
	int			i = 0;
	int			o = 0;

	while (i < k->len)
	{
		uint8		part = k->bytes[i];

		memcpy(out + o, k->bytes + i + 1, part);
		o += part;
		i += 1 + part;
	}
}

/* The text a packed key came from, each part's length and then its bytes, appended to s. */
static inline void
packed_append_text(StringInfo s, const unsigned char *bytes, int len)
{
	static const char digits[] = "0123456789abcdef";
	int			i = 0;

	while (i < len)
	{
		uint8		part = bytes[i++];
		int			j;

		appendStringInfo(s, "%d:", part * 2);
		enlargeStringInfo(s, part * 2);
		for (j = 0; j < part; j++)
		{
			s->data[s->len++] = digits[bytes[i + j] >> 4];
			s->data[s->len++] = digits[bytes[i + j] & 0xf];
		}
		s->data[s->len] = '\0';
		i += part;
	}
}

/*
 * A key's text of KYBER_KEY_SIZE or more is held by read sets as its digest: an empty part, then 16
 * bytes of two hashes of the whole text, `0:32:<hex>`. Every process writes the same digest for one
 * text, so a read set and a change name a long key alike, and two texts that share a digest only make a
 * change reach a query it did not change, never miss one. A key of one column never has two parts, so
 * nothing reads a digest's bytes as a column's value (key_point). The delta path holds keys whole.
 */
#define KEY_DIGEST_LEN 37

static inline void
key_digest(const char *text, size_t len, char *out)
{
	static const char digits[] = "0123456789abcdef";
	uint64		h[2];
	int			o = 5;
	int			i,
				j;

	h[0] = hash_bytes_extended((const unsigned char *) text, (int) len, 0);
	h[1] = hash_bytes_extended((const unsigned char *) text, (int) len, UINT64CONST(0x9e3779b97f4a7c15));
	memcpy(out, "0:32:", 5);
	for (i = 0; i < 2; i++)
		for (j = 7; j >= 0; j--)
		{
			uint8		b = (uint8) (h[i] >> (j * 8));

			out[o++] = digits[b >> 4];
			out[o++] = digits[b & 0xf];
		}
	out[o] = '\0';
}

/* A key's text as a read set holds it: itself, or its digest where it is too long to hold whole. */
static inline void
key_fit(StringInfo s)
{
	char		digest[KEY_DIGEST_LEN + 1];

	if (s->len < KYBER_KEY_SIZE)
		return;
	key_digest(s->data, s->len, digest);
	resetStringInfo(s);
	appendBinaryStringInfo(s, digest, KEY_DIGEST_LEN);
}

#endif							/* KYBER_PACKED_H */
