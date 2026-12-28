with source as (
    select * from {{ source('base_dos_dados_raw', 'br_tse_eleicoes__resultados_candidato_municipio') }}
),

cleaned as (
    select
        cast(ano as {{ dbt.type_string() }})
            || '-' || cast(turno as {{ dbt.type_string() }})
            || '-' || cast(id_municipio as {{ dbt.type_string() }})
            || '-' || cast(sequencial_candidato as {{ dbt.type_string() }}) as resultado_key,
        cast(ano as {{ dbt.type_int() }}) as ano_eleicao,
        cast(turno as {{ dbt.type_int() }}) as turno,
        upper(trim(cast(sigla_uf as {{ dbt.type_string() }}))) as sigla_uf,
        cast(id_municipio as {{ dbt.type_string() }}) as id_municipio,
        cast(id_municipio_tse as {{ dbt.type_string() }}) as id_municipio_tse,
        lower(trim(cast(cargo as {{ dbt.type_string() }}))) as cargo,
        upper(trim(cast(sigla_partido as {{ dbt.type_string() }}))) as sigla_partido,
        cast(sequencial_candidato as {{ dbt.type_string() }}) as sequencial_candidato,
        coalesce(cast(votos as {{ dbt.type_bigint() }}), 0) as votos,
        lower(trim(cast(resultado as {{ dbt.type_string() }}))) as resultado,
        coalesce(
            lower(trim(cast(resultado as {{ dbt.type_string() }}))) in (
                'eleito',
                'eleito por qp',
                'eleito por media',
                'eleito por média'
            ),
            false
        ) as is_eleito
    from source
    where sequencial_candidato is not null
      and id_municipio is not null
)

select * from cleaned
