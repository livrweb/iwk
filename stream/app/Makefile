CC ?= gcc
CFLAGS ?= -O2 -Wall -Wextra -std=c11

UNAME_S := $(shell uname -s 2>/dev/null || echo Windows)

ifeq ($(OS),Windows_NT)
  TARGET = stream_helper.exe
  LDFLAGS = -lws2_32 -luser32
else
  TARGET = stream_helper
  LDFLAGS = -pthread
endif

.PHONY: all clean windows

all: $(TARGET)

$(TARGET): stream_helper.c
	$(CC) $(CFLAGS) -o $(TARGET) stream_helper.c $(LDFLAGS)

windows: stream_helper.c
	x86_64-w64-mingw32-gcc $(CFLAGS) -o stream_helper.exe stream_helper.c -lws2_32 -luser32

clean:
	rm -f stream_helper stream_helper.exe
