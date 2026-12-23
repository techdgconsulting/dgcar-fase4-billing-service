ALTER TABLE billing_orcamento_itens DROP CONSTRAINT billing_orcamento_itens_pkey;
ALTER TABLE billing_orcamento_itens ADD COLUMN linha_id BIGINT GENERATED ALWAYS AS IDENTITY;
ALTER TABLE billing_orcamento_itens ADD CONSTRAINT billing_orcamento_itens_pkey PRIMARY KEY (linha_id);
CREATE INDEX billing_orcamento_itens_referencia ON billing_orcamento_itens (orcamento_id,tipo,referencia_id,linha_id);
