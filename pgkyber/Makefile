# pgkyber, built with PGXS: make PG_CONFIG=/path/to/pg_config && make install PG_CONFIG=…
MODULE_big = pgkyber
OBJS = src/pgkyber.o src/observer.o src/decoder.o src/worker.o
EXTENSION = pgkyber
DATA = sql/pgkyber--0.1.0.sql
PG_CPPFLAGS = -Isrc
REGRESS = capture decode
REGRESS_OPTS = --inputdir=test --outputdir=test --load-extension=pgkyber

PG_CONFIG ?= pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
