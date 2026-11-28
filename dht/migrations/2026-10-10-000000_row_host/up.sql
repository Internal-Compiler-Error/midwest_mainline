-- who added a row, for the per-host quota: the IPv4 address, or the IPv6 /64, of the peer that
-- announced it or the node that put the item. IPv6 rows from before have none and don't count.
alter table peer add column host text;
update peer set host = ip_addr where ip_addr not like '%:%';
create index 'peer-host' on peer(host) where host is not null;
alter table item add column host text;
create index 'item-host' on item(host) where host is not null;
