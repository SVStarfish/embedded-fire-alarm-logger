CC = gcc

CFLAGS = -O2 -Wall -Wextra

LDLIBS = -lsqlite3 -lmosquitto -lpthread

PREFIX ?= /usr/local

BINARY = arduino_bridge

all: $(BINARY)

$(BINARY): arduino_bridge.c
	$(CC) $(CFLAGS) -o $@ $< $(LDLIBS)

clean:
	rm -f $(BINARY)

install: $(BINARY)
	install -d $(DESTDIR)$(PREFIX)/bin
	install -m 755 $(BINARY) $(DESTDIR)$(PREFIX)/bin/

.PHONY: all clean install
