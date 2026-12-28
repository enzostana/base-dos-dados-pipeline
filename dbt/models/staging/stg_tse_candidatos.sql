with source as (
    select * from {{ source('base_dos_dados_raw', 'br_tse_eleicoes__candidatos') }}
),

cleaned as (
    select
        cast(ano as {{ dbt.type_string() }})
            || '-' || cast(sequencial_candidato as {{ dbt.type_string() }}) as candidato_key,
        cast(ano as {{ dbt.type_int() }}) as ano_eleicao,
        upper(trim(cast(sigla_uf as {{ dbt.type_string() }}))) as sigla_uf,
        cast(id_municipio as {{ dbt.type_string() }}) as id_municipio,
        cast(sequencial_candidato as {{ dbt.type_string() }}) as sequencial_candidato,
        cast(numero_candidato as {{ dbt.type_string() }}) as numero_candidato,
        trim(cast(nome_urna as {{ dbt.type_string() }})) as nome_urna,
        lower(trim(cast(cargo as {{ dbt.type_string() }}))) as cargo,
        upper(trim(cast(sigla_partido as {{ dbt.type_string() }}))) as sigla_partido,
        case
            when lower(trim(cast(genero as {{ dbt.type_string() }}))) in ('feminino', 'masculino')
                then lower(trim(cast(genero as {{ dbt.type_string() }})))
            else 'nao_informado'
        end as genero,
        lower(trim(cast(raca as {{ dbt.type_string() }}))) as raca,
        lower(trim(cast(instrucao as {{ dbt.type_string() }}))) as instrucao,
        cast(idade as {{ dbt.type_int() }}) as idade,
        lower(trim(cast(situacao as {{ dbt.type_string() }}))) as situacao
    from source
    where sequencial_candidato is not null
)

select * from cleaned
