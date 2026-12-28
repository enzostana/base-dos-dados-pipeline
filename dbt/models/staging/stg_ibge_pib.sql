with source as (
    select * from {{ source('base_dos_dados_raw', 'br_ibge_pib__municipio') }}
),

cleaned as (
    select
        cast(id_municipio as {{ dbt.type_string() }})
            || '-' || cast(ano as {{ dbt.type_string() }}) as pib_municipio_ano_key,
        cast(id_municipio as {{ dbt.type_string() }}) as id_municipio,
        cast(ano as {{ dbt.type_int() }}) as ano_pib,
        cast(pib as {{ dbt.type_bigint() }}) as pib_brl,
        round(cast(pib as {{ dbt.type_float() }}) / 1000000.0, 2) as pib_milhoes_brl,
        cast(impostos_liquidos as {{ dbt.type_bigint() }}) as impostos_liquidos_brl,
        cast(va as {{ dbt.type_bigint() }}) as va_total_brl,
        cast(va_agropecuaria as {{ dbt.type_bigint() }}) as va_agropecuaria_brl,
        cast(va_industria as {{ dbt.type_bigint() }}) as va_industria_brl,
        cast(va_servicos as {{ dbt.type_bigint() }}) as va_servicos_brl,
        cast(va_adespss as {{ dbt.type_bigint() }}) as va_adespss_brl
    from source
    where id_municipio is not null
      and ano is not null
      and pib is not null
)

select * from cleaned
