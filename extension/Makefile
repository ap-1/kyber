# kyber, built with PGXS: make PG_CONFIG=/path/to/pg_config && make install PG_CONFIG=…
MODULE_big = kyber
OBJS = src/kyber.o src/observer.o src/decoder.o src/worker.o src/delivery.o src/delta.o
EXTENSION = kyber
DATA = sql/kyber--0.1.0.sql
PG_CPPFLAGS = -Isrc
REGRESS = capture decode decode_error
REGRESS_OPTS = --inputdir=test --outputdir=test --load-extension=kyber

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
