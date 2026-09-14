CREATE TABLE server_identity (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    instance_id UUID NOT NULL DEFAULT gen_random_uuid()
);

INSERT INTO server_identity (singleton) VALUES (TRUE);
