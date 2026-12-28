with source as (
    select * from {{ source('base_dos_dados_raw', 'br_ibge_pib__municipio') }}
),

cleaned as (
    select
        cast(id_municipio as varchar) || '-' || cast(ano as varchar) as pib_municipio_ano_key,
        cast(id_municipio as varchar) as id_municipio,
        cast(ano as integer) as ano_pib,
        cast(pib as bigint) as pib_brl,
        round(cast(pib as double) / 1000000.0, 2) as pib_milhoes_brl,
        cast(impostos_liquidos as bigint) as impostos_liquidos_brl,
        cast(va as bigint) as va_total_brl,
        cast(va_agropecuaria as bigint) as va_agropecuaria_brl,
        cast(va_industria as bigint) as va_industria_brl,
        cast(va_servicos as bigint) as va_servicos_brl,
        cast(va_adespss as bigint) as va_adespss_brl
    from source
    where id_municipio is not null
      and ano is not null
      and pib is not null
)

select * from cleaned
