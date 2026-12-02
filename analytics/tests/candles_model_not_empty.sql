select 1
where (select count() from {{ ref('fct_candles') }}) = 0
