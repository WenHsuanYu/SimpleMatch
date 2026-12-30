package com.simplematch.tradingquery.model;

import com.simplematch.marketreference.InstrumentRef;

/** Order identity and instrument metadata shared across order and execution read models. */
public record QueryOrderIdentity(
    String orderId, String accountId, InstrumentRef instrument, String side) {}
