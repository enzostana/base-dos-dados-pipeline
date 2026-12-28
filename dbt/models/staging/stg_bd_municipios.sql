with source as (
    select * from {{ source('base_dos_dados_raw', 'br_bd_diretorios_brasil__municipio') }}
),

cleaned as (
    select
        cast(id_municipio as varchar) as id_municipio,
        cast(id_municipio_tse as varchar) as id_municipio_tse,
        trim(cast(nome as varchar)) as nome_municipio,
        upper(trim(cast(sigla_uf as varchar))) as sigla_uf,
        trim(cast(nome_uf as varchar)) as nome_uf,
        trim(cast(nome_regiao as varchar)) as nome_regiao,
        trim(cast(nome_regiao_imediata as varchar)) as nome_regiao_imediata,
        trim(cast(nome_regiao_intermediaria as varchar)) as nome_regiao_intermediaria,
        cast(capital_uf as integer) = 1 as is_capital_uf
    from source
    where id_municipio is not null
)

select * from cleaned
