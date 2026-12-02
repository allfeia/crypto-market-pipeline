select 1
where (select count() from {{ ref('fct_exchange_spread') }}) = 0
