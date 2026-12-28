{{ config(severity='warn') }}
-- Warns if any municipality in the directory lacks GDP data for the global
-- maximum IBGE GDP reference year (and would therefore be excluded by the
-- INNER JOIN in int_municipio_economia, e.g., newly emancipated municipalities).

with max_ano as (
    select max(ano_pib) as ano_pib_max_global
    from {{ ref('stg_ibge_pib') }}
),

latest_pib as (
    select p.id_municipio
    from {{ ref('stg_ibge_pib') }} as p
    inner join max_ano as ma
        on p.ano_pib = ma.ano_pib_max_global
)

select
    m.id_municipio,
    m.nome_municipio,
    m.sigla_uf
from {{ ref('stg_bd_municipios') }} as m
left join latest_pib as p
    on m.id_municipio = p.id_municipio
where p.id_municipio is null
