CREATE TABLE billing_republicacoes_geracao (
    operacao_id UUID PRIMARY KEY,
    evento_id UUID NOT NULL REFERENCES billing_outbox(id),
    operador_id UUID NOT NULL,
    motivo VARCHAR(500) NOT NULL CHECK (length(btrim(motivo)) BETWEEN 1 AND 500),
    solicitada_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    publicada_em TIMESTAMPTZ
);
CREATE UNIQUE INDEX billing_republicacao_geracao_pendente_idx
    ON billing_republicacoes_geracao(evento_id) WHERE publicada_em IS NULL;
