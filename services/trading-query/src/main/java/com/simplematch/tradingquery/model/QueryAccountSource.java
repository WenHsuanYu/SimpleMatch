package com.simplematch.tradingquery.model;

/** Source projection event and timestamp shared across account read models. */
public record QueryAccountSource(String eventId, long updatedAtUnixMs) {}
