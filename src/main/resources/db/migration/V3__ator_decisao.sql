ALTER TABLE billing_decisoes ADD COLUMN cliente_id BIGINT CHECK (cliente_id > 0);
ALTER TABLE billing_decisoes ADD COLUMN identidade_id UUID;
