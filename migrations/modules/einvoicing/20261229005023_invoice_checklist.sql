-- What a person marked as not needed in the tables of a year, by the row of the
-- received tables. Rows that the review of Connect tables left out count the
-- same and stay in their own table.
CREATE TABLE einvoicing_not_needed (
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    inbox_id BIGINT NOT NULL REFERENCES e_inbox(id) ON DELETE CASCADE,
    marked_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    actor UUID NOT NULL,
    -- The name at that time.
    marked_by TEXT NOT NULL,
    PRIMARY KEY (table_id, row_id)
);
CREATE INDEX einvoicing_not_needed_document ON einvoicing_not_needed (inbox_id);

-- What belongs to the last decision a person made here, beside the decision
-- itself. That one stands in the journal of the answers, where older decisions
-- and those of the postman stand too.
CREATE TABLE einvoicing_received_decisions (
    inbox_id BIGINT PRIMARY KEY REFERENCES e_inbox(id) ON DELETE CASCADE,
    -- Its entry in the journal. NULL: the decision was made elsewhere and only a
    -- message about it waits here.
    entry UUID,
    -- What was linked then: [{"column": 5, "record": 10, "row": 3}]. A column of
    -- a year table, its record and the row of the received tables it pointed to.
    links JSONB NOT NULL DEFAULT '[]',
    -- The message to the supplier that nobody tried to send yet. It goes away in
    -- the transaction that reserves its only try.
    message JSONB,
    -- When to tell the postman next. NULL: nothing is left to tell.
    tell_at TIMESTAMPTZ,
    failures INTEGER NOT NULL DEFAULT 0,
    failure TEXT NOT NULL DEFAULT ''
);
CREATE INDEX einvoicing_received_decisions_waiting ON einvoicing_received_decisions (tell_at) WHERE tell_at IS NOT NULL;
