BEGIN;
ALTER TABLE outbox_event
    ADD COLUMN IF NOT EXISTS traceparent text,
    ADD COLUMN IF NOT EXISTS tracestate text,
    DROP CONSTRAINT IF EXISTS outbox_event_source_check;
ALTER TABLE outbox_event ADD CONSTRAINT outbox_event_source_check CHECK (
    (traceparent IS NULL AND tracestate IS NULL) OR
    (traceparent IS NOT NULL AND octet_length(traceparent)=55
     AND traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$'
     AND substring(traceparent,4,32) <> repeat('0',32)
     AND substring(traceparent,37,16) <> repeat('0',16)
     AND (tracestate IS NULL OR (octet_length(tracestate) BETWEEN 1 AND 512 AND tracestate !~ '[[:cntrl:]]')))
);
COMMIT;
