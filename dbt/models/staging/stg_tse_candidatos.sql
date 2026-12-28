with source as (
    select * from {{ source('base_dos_dados_raw', 'br_tse_eleicoes__candidatos') }}
),

cleaned as (
    select
        cast(ano as varchar) || '-' || cast(sequencial_candidato as varchar) as candidato_key,
        cast(ano as integer) as ano_eleicao,
        upper(trim(cast(sigla_uf as varchar))) as sigla_uf,
        cast(id_municipio as varchar) as id_municipio,
        cast(sequencial_candidato as varchar) as sequencial_candidato,
        cast(numero_candidato as varchar) as numero_candidato,
        trim(cast(nome_urna as varchar)) as nome_urna,
        lower(trim(cast(cargo as varchar))) as cargo,
        upper(trim(cast(sigla_partido as varchar))) as sigla_partido,
        lower(trim(cast(genero as varchar))) as genero,
        lower(trim(cast(raca as varchar))) as raca,
        lower(trim(cast(instrucao as varchar))) as instrucao,
        cast(idade as integer) as idade,
        lower(trim(cast(situacao as varchar))) as situacao
    from source
    where sequencial_candidato is not null
)

select * from cleaned
