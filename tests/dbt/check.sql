-- после второго прохода: 5 операций, у 2 и 3 последние версии, у клиента 1 две версии в SCD2
do $$
declare n int;
begin
    select count(*) into n from dds.fact_card_txn;
    if n <> 5 then raise exception 'в факте % строк вместо 5', n; end if;
    select count(*) into n from dds.fact_card_txn where (txn_id = 2 and status = 'posted') or (txn_id = 3 and is_deleted);
    if n <> 2 then raise exception 'инкремент не применил новые версии'; end if;
    select count(*) into n from dds.dim_client where client_id = 1;
    if n <> 2 then raise exception 'у клиента 1 % версий вместо 2', n; end if;
    -- в Greenplum 7 нет pg_partitions из шестой версии, партиции видны через pg_partition_tree
    select count(*) into n from pg_partition_tree('dds.fact_card_txn') where isleaf;
    if n < 24 then raise exception 'факт не партиционирован по месяцам (% партиций)', n; end if;
    -- партиции добавляются вперёд, и строка за февраль 2027 лежит в своей, а не в default
    select count(*) into n
    from dds.fact_card_txn f join pg_class c on c.oid = f.tableoid
    where f.txn_id = 5 and pg_get_expr(c.relpartbound, c.oid) like '%2027-02-01%2027-03-01%';
    if n <> 1 then raise exception 'операция за февраль 2027 не попала в свою партицию'; end if;
    -- сегмент берётся на момент операции: 1 сентября клиент 1 ещё mass
    select count(*) into n from marts.mart_daily_turnover where segment = 'unknown';
    if n <> 0 then raise exception 'операции без версии клиента: %', n; end if;
    select count(*) into n from marts.mart_daily_turnover where txn_date = '2026-09-01' and segment = 'mass';
    if n <> 1 then raise exception 'сегмент на дату операции определён неверно'; end if;
    -- витрина инкрементальная: день 4 сентября пришёл второй выгрузкой и должен в ней быть
    select count(*) into n from marts.mart_daily_turnover where txn_date = '2026-09-04' and turnover_kzt = 300;
    if n <> 1 then raise exception 'инкремент витрины не подхватил новый день'; end if;
end $$;
select pg_get_table_distributedby('dds.fact_card_txn'::regclass);
