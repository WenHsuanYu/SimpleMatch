-- Every row must correlate the permanent order, source event, physical delivery and projections.
WITH admissions AS (
    SELECT * FROM risk_service.admission_journal
    WHERE account_id = :'account_id'::uuid
), completed AS (
    SELECT jsonb_build_object(
        'clOrdId', a.cl_ord_id, 'orderId', a.order_id, 'commandId', a.command_id,
        'accountId', a.account_id, 'state', a.state,
        'partition', a.routing_partition, 'venueMic', a.venue_mic, 'symbol', a.symbol,
        'side', a.side, 'tif', a.tif, 'orderType', a.order_type,
        'quantity', a.quantity, 'priceUnits', a.limit_price_units,
        'artifactSha256', a.artifact_content_sha256,
        'routeVersion', a.routing_algorithm_version, 'tradingDay', a.trading_day,
        'outboxCount', (SELECT count(*) FROM risk_service.outbox
            WHERE topic = 'matching.commands' AND message_key = a.command_id::text),
        'orderStatus', p.status, 'filled', p.cumulative_quantity_shares,
        'leaves', p.leaves_quantity_shares, 'reservationStatus', r.status,
        'reserved', r.reserved_notional, 'remaining', r.remaining_quantity,
        'eventId', encode(u.event_id, 'hex'),
        'sourcePartition', u.partition_id, 'sourceOffset', u.offset_value,
        'sourceInputOffset', u.source_input_offset, 'deliveryExecId', d.exec_id,
        'queryStatus', q.state,
        'payloadHash', encode(u.payload_sha256, 'hex'),
        'accountHash', encode(ai.payload_sha256, 'hex'),
        'persistenceHash', encode(pi.payload_sha256, 'hex'),
        'fixHash', encode(fi.payload_sha256, 'hex'), 'rawPayload', encode(fi.raw_payload, 'hex'),
        'queryHash', encode(qi.payload_sha256, 'hex')
    ) AS fact
    FROM admissions a
    JOIN persistence.matching_order_projections p
        ON p.order_id = a.order_id AND p.account_id = a.account_id
        AND p.venue_mic = a.venue_mic AND p.symbol = a.symbol AND p.side = '1'
    JOIN account_service.account_reservations r
        ON r.order_id = a.order_id AND r.account_id = a.account_id
        AND r.reservation_id = a.reservation_id AND r.venue_mic = a.venue_mic
        AND r.symbol = a.symbol AND r.side = a.side AND r.quantity = a.quantity
        AND r.filled_quantity = 0
    JOIN quickfix_gateway.fix_delivery_intents d
        ON d.recipient_order_id = a.order_id AND d.event_id = p.last_event_id
        AND d.status = 'SENT'
        AND d.order_id = 'O-' || a.cl_ord_id AND d.client_order_id = a.cl_ord_id
        AND d.symbol = a.symbol AND d.side = '1' AND d.order_quantity = a.quantity
        AND d.exec_type = '4' AND d.ord_status = '4'
        AND d.cumulative_quantity = 0 AND d.leaves_quantity = a.quantity
    JOIN unified_market_data.unified_source_inbox u
        ON u.event_id = p.last_event_id AND u.partition_id = d.source_partition
        AND u.offset_value = d.source_offset
    JOIN persistence.matching_event_inbox pi ON pi.event_id = u.event_id
    JOIN account_service.matching_event_inbox ai ON ai.event_id = u.event_id
    JOIN quickfix_gateway.matching_event_inbox fi ON fi.event_id = u.event_id
    JOIN query_service.projection_inbox qi ON qi.event_id = encode(u.event_id, 'hex')
        AND qi.source_topic = 'matching.events' AND qi.partition_id = u.partition_id
        AND qi.offset_value = u.offset_value
    JOIN query_service.order_read_model q ON q.order_id = a.order_id
        AND q.account_id = a.account_id AND q.last_event_id = qi.event_id
        AND q.source_partition_id = u.partition_id AND q.source_offset_value = u.offset_value
        AND q.venue_mic = a.venue_mic AND q.symbol = a.symbol AND q.side = a.side
        AND q.leaves_quantity_shares = a.quantity
)
SELECT jsonb_build_object(
    'rows', (SELECT coalesce(jsonb_agg(fact ORDER BY fact->>'clOrdId'), '[]'::jsonb)
        FROM completed),
    'admissionCount', (SELECT count(*) FROM admissions),
    'reservationCount', (SELECT count(*) FROM account_service.account_reservations
        WHERE account_id = :'account_id'::uuid),
    'eventCount', (SELECT count(*) FROM unified_market_data.unified_source_inbox),
    'persistenceCount', (SELECT count(*) FROM persistence.matching_order_projections),
    'queryCount', (SELECT count(*) FROM query_service.order_read_model),
    'tradeCount', (SELECT count(*) FROM persistence.trades),
    'fillCount', (SELECT count(*) FROM persistence.order_fills),
    'restingCount', (SELECT count(*) FROM unified_market_data.unified_order_book_entries),
    'deliveryCount', (SELECT count(*) FROM quickfix_gateway.fix_delivery_intents d
        JOIN admissions a ON a.order_id = d.recipient_order_id),
    'limitRestored', (SELECT limit_total_notional = available_notional
        AND reserved_notional = 0 AND utilized_notional = 0
        FROM account_service.account_limits
        WHERE account_id = :'account_id'::uuid AND trading_day = :'trading_day'::date),
    'quarantineCount', (SELECT count(*) FROM persistence.matching_consumer_quarantines
        WHERE status = 'QUARANTINED')
        + (SELECT count(*) FROM account_service.matching_event_consumer_quarantines
            WHERE status = 'QUARANTINED')
        + (SELECT count(*) FROM quickfix_gateway.matching_consumer_quarantines
            WHERE status = 'QUARANTINED')
)::text;
