ALTER TABLE billing_cobrancas DROP CONSTRAINT billing_cobrancas_status_check;
ALTER TABLE billing_cobrancas ADD CONSTRAINT billing_cobrancas_status_check CHECK (status IN ('AGUARDANDO_APURACAO','APURADA','DIVERGENCIA_APURACAO'));
ALTER TABLE billing_cobrancas ADD COLUMN apuracao JSONB;
ALTER TABLE billing_cobrancas ADD CONSTRAINT billing_cobrancas_valor_apurado_check CHECK ((status='APURADA' AND valor IS NOT NULL AND apuracao IS NOT NULL) OR (status<>'APURADA' AND valor IS NULL));
