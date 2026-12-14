# pixelshift
A pixel-art view of live Hermes Factory work.

## Private worker snapshot

The authenticated Webapp snapshot observes the configured board through stock
Kanban GETs and corroborates a worker with stock Gateway observation RPCs. It
does not mutate tasks or perform operator actions. The stock GET handlers can
still run internal `init_db` housekeeping; read-only here does not mean that
Hermes makes no internal disk writes.
