# kyber, built with PGXS: make PG_CONFIG=/path/to/pg_config && make install PG_CONFIG=…
MODULE_big = kyber
OBJS = src/kyber.o src/observer.o src/decoder.o src/worker.o src/delivery.o src/delta.o src/core_bridge.o src/ivm.o src/tick.o src/sweep.o src/coalesce.o src/track.o src/maintain.o
EXTENSION = kyber
DATA = sql/kyber--0.1.0.sql sql/kyber--0.1.1.sql sql/kyber--0.1.2.sql sql/kyber--0.2.0.sql \
       sql/kyber--0.1.0--0.1.1.sql sql/kyber--0.1.1--0.1.2.sql sql/kyber--0.1.2--0.2.0.sql
PG_CPPFLAGS = -Isrc
REGRESS = install capture decode decode_error
REGRESS_OPTS = --inputdir=test --outputdir=test --load-extension=kyber

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)

src/decoder.o src/decoder.bc: src/keys.h src/packed.h src/dictionary.h src/stabbing.h
src/observer.o src/observer.bc: src/packed.h src/keypile.h

# The PGXN release, kyber-<version>.zip: META.json and the sources of the commit checked out, without the crash hunt, which needs a Postgres built for it.
EXTVERSION = $(shell sed -n "s/^default_version = '\(.*\)'/\1/p" kyber.control)
dist:
	git archive --format zip --prefix=$(EXTENSION)-$(EXTVERSION)/ -o $(EXTENSION)-$(EXTVERSION).zip HEAD -- . ':!test/hunt'
.PHONY: dist
