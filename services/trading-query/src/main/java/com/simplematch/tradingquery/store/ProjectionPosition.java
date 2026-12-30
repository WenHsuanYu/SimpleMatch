package com.simplematch.tradingquery.store;

/** Exact source position carried through one durable query projection operation. */
record ProjectionPosition(int partition, long offset, long observedAtUnixMs) {}
