with source as (
    select * from {{ source('base_dos_dados_raw', 'br_bd_diretorios_brasil__municipio') }}
),

cleaned as (
    select
        cast(id_municipio as {{ dbt.type_string() }}) as id_municipio,
        cast(id_municipio_tse as {{ dbt.type_string() }}) as id_municipio_tse,
        trim(cast(nome as {{ dbt.type_string() }})) as nome_municipio,
        upper(trim(cast(sigla_uf as {{ dbt.type_string() }}))) as sigla_uf,
        trim(cast(nome_uf as {{ dbt.type_string() }})) as nome_uf,
        trim(cast(nome_regiao as {{ dbt.type_string() }})) as nome_regiao,
        trim(cast(nome_regiao_imediata as {{ dbt.type_string() }})) as nome_regiao_imediata,
        trim(cast(nome_regiao_intermediaria as {{ dbt.type_string() }})) as nome_regiao_intermediaria,
        coalesce(cast(capital_uf as {{ dbt.type_int() }}) = 1, false) as is_capital_uf
    from source
    where id_municipio is not null
)

select * from cleaned
