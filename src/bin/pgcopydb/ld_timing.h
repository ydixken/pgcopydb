/* Process-local timing for single-slot CDC benchmarks. */
#ifndef LD_TIMING_H
#define LD_TIMING_H

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>

typedef struct CdcTiming
{
	FILE *file;
	uint64_t bytes;
} CdcTiming;

void cdc_timing_open(CdcTiming *timing, int worker);
uint64_t cdc_timing_now(CdcTiming *timing);
void cdc_timing_span(CdcTiming *timing, const char *event, uint64_t start);
void cdc_timing_close(CdcTiming *timing, bool complete);

#endif
