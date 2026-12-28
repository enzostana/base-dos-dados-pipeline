with source as (
    select * from {{ source('base_dos_dados_raw', 'br_tse_eleicoes__resultados_candidato_municipio') }}
),

cleaned as (
    select
        cast(ano as varchar)
            || '-' || cast(turno as varchar)
            || '-' || cast(id_municipio as varchar)
            || '-' || cast(sequencial_candidato as varchar) as resultado_key,
        cast(ano as integer) as ano_eleicao,
        cast(turno as integer) as turno,
        upper(trim(cast(sigla_uf as varchar))) as sigla_uf,
        cast(id_municipio as varchar) as id_municipio,
        cast(id_municipio_tse as varchar) as id_municipio_tse,
        lower(trim(cast(cargo as varchar))) as cargo,
        upper(trim(cast(sigla_partido as varchar))) as sigla_partido,
        cast(sequencial_candidato as varchar) as sequencial_candidato,
        cast(votos as bigint) as votos,
        lower(trim(cast(resultado as varchar))) as resultado,
        lower(trim(cast(resultado as varchar))) in (
            'eleito',
            'eleito por qp',
            'eleito por media',
            'eleito por média'
        ) as is_eleito
    from source
    where sequencial_candidato is not null
      and id_municipio is not null
)

select * from cleaned
