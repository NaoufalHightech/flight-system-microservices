-- Ajout de la colonne event_uuid pour l'idempotence du consumer
-- Cette colonne stocke l'identifiant unique stable de chaque événement
ALTER TABLE outbox ADD COLUMN event_uuid VARCHAR(36) NOT NULL DEFAULT '';

-- Index unique pour garantir l'idempotence et éviter les doublons
CREATE UNIQUE INDEX idx_outbox_event_uuid ON outbox(event_uuid);
