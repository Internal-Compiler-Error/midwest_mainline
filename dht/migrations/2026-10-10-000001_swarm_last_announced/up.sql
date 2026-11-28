-- when a swarm was last announced to, so a node keeping a bounded store lets the stalest swarm
-- go for a new one
alter table swarm add column last_announced bigint not null default 0;
update swarm set last_announced = coalesce((select max(last_announced) from peer where peer.swarm = swarm.info_hash), 0);
create index 'swarm-last_announced' on swarm(last_announced);
