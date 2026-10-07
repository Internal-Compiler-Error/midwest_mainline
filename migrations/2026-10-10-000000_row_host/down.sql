drop index 'item-host';
alter table item drop column host;
drop index 'peer-host';
alter table peer drop column host;
