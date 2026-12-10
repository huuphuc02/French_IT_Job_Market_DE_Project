{{ config(materialized='table') }}

with lifecycle as (

    select *
    from {{ ref('int_offer_lifecycle') }}

),

dim_dates as (

    select *
    from {{ ref('dim_date') }}

),

joined as (

    select
        l.offer_id,
        l.title,
        l.description,

        -- Date keys (DATE grain)
        dc.date_day as date_key_created,
        du.date_day as date_key_updated,
        de.date_day as date_key_expired,

        -- Lifecycle
        l.is_active,
        l.date_created,
        l.date_updated,
        l.date_expired,
        l.offer_lifetime_days,

        -- Dimension keys
        {{ dbt_utils.generate_surrogate_key(["coalesce(l.commune_name, '')", "coalesce(l.code_postal, '')"]) }} as location_key,
        {{ dbt_utils.generate_surrogate_key(["coalesce(l.company_name, '')", "coalesce(l.naf_code, '')", "coalesce(l.sector_code, '')"]) }} as company_key,
        {{ dbt_utils.generate_surrogate_key(["coalesce(l.rome_code, '')"]) }} as rome_key,

        -- Measures / descriptive attributes carried in the fact
        case l.contract_type
            when 'MIS' then 'Interim'
            when 'LIB' then 'Liberal'
            when 'APP' then 'Apprenticeship'
            when 'PRO' then 'Professional training contract'
            else l.contract_type
        end as contract_type,
        l.contract_type_label,
        l.is_alternance,

        case 
            when l.experience_required = 'E' then 'Required'
            when l.experience_required = 'D' then 'Beginner accepted'
            when l.experience_required = 'S' then 'Desired'
            else ''
        end as experience_required,
        case 
            -- Keep this API label distinct from an explicit duration of 0 years.
            when l.experience_label = 'Débutant accepté' then 'Beginners Accepted'
            when l.experience_label = 'Expérience exigée' then 'Experience required (not specified)'
            else {{ first_element("l.experience_label", "' - '") }}
        end as experience_label,
        l.qualification_label,

        IF(l.salary_min_annual BETWEEN 15000 AND 250000, l.salary_min_annual, NULL) as salary_min_annual,
        IF(l.salary_max_annual BETWEEN 15000 AND 250000, l.salary_max_annual, NULL) as salary_max_annual,
        l.salary_text,
        l.num_positions

    from lifecycle l

    left join dim_dates dc
        on l.date_created is not null
       and date(l.date_created) = dc.date_day

    left join dim_dates du
        on l.date_updated is not null
       and date(l.date_updated) = du.date_day

    left join dim_dates de
        on l.date_expired is not null
       and date(l.date_expired) = de.date_day

),

experience_grouped as (
    select
        * except (experience_text),
        case experience_label
            -- "Débutant accepté" means that beginners may apply, not that the
            -- role has a zero-month requirement. Infer a group only when the
            -- offer itself provides a clear duration or seniority cue.
            when 'Beginners Accepted' then
                case
                    -- Explicit duration always wins over title wording.
                    when regexp_contains(experience_text, r'(^|[^0-9])(5|6|7|8|9|[1-9][0-9])\s*(an|ans|année|années)\b')
                        then 'Senior (5+ years)'
                    when regexp_contains(experience_text, r'\b2\s*(à|a|-)\s*3\s*(an|ans|année|années)\b')
                        then 'Mid-Level (2-3 years)'
                    when regexp_contains(experience_text, r'(^|[^0-9])(3|4)\s*(an|ans|année|années)\b')
                        then 'Experienced (3-5 years)'
                    when regexp_contains(experience_text, r'(^|[^0-9])2\s*(an|ans|année|années)\b')
                        then 'Mid-Level (2-3 years)'
                    when regexp_contains(experience_text, r'(^|[^0-9])1\s*(an|ans|année|années)\b|\b(12|18)\s*mois\b')
                        then 'Junior (6-18 months)'
                    when regexp_contains(experience_text, r'\b(0|[1-6])\s*mois\b')
                        then 'Entry Level (0-6 months)'
                    -- Text cues are deliberately limited to unambiguous terms.
                    when regexp_contains(experience_text, r'\b(senior|lead|expert|architecte)\b')
                        then 'Senior (5+ years)'
                    when regexp_contains(experience_text, r'\b(confirmé|confirmée)\b')
                        then 'Experienced (3-5 years)'
                    when regexp_contains(experience_text, r'\bjunior\b')
                        then 'Junior (6-18 months)'
                    when regexp_contains(experience_text, r'\b(sans expérience|aucune expérience|débutant|débutante|sortie d.école|jeune diplômé|jeune diplômée|première expérience)\b')
                        then 'Entry Level (0-6 months)'
                    else 'Not Specified'
                end
            -- Entry level: 0 to 6 months
            when '0 An(s)'                             then 'Entry Level (0-6 months)'
            when '2 Mois'                              then 'Entry Level (0-6 months)'
            when '3 Mois'                              then 'Entry Level (0-6 months)'
            when '4 Mois'                              then 'Entry Level (0-6 months)'
            when '5 Mois'                              then 'Entry Level (0-6 months)'
            when '6 Mois'                              then 'Entry Level (0-6 months)'
            -- Junior: 6 to 18 months
            when '12 Mois'                             then 'Junior (6-18 months)'
            when '18 Mois'                             then 'Junior (6-18 months)'
            when '1 An(s)'                             then 'Junior (6-18 months)'
            -- Mid-level: 2 to 3 years
            when '2 An(s)'                             then 'Mid-Level (2-3 years)'
            when '24 Mois'                             then 'Mid-Level (2-3 years)'
            when '32 Mois'                             then 'Mid-Level (2-3 years)'
            when '36 Mois'                             then 'Mid-Level (2-3 years)'
            -- Experienced: 3 to 5 years
            when '3 An(s)'                             then 'Experienced (3-5 years)'
            when '4 An(s)'                             then 'Experienced (3-5 years)'
            when '48 Mois'                             then 'Experienced (3-5 years)'
            -- Senior: 5+ years
            when '5 An(s)'                             then 'Senior (5+ years)'
            when '6 An(s)'                             then 'Senior (5+ years)'
            when '7 An(s)'                             then 'Senior (5+ years)'
            when '8 An(s)'                             then 'Senior (5+ years)'
            when '9 An(s)'                             then 'Senior (5+ years)'
            when '10 An(s)'                            then 'Senior (5+ years)'
            when '11 An(s)'                            then 'Senior (5+ years)'
            when '15 An(s)'                            then 'Senior (5+ years)'
            -- Unknown
            when 'Experience required (not specified)' then 'Not Specified'
            else                                            'Not Specified'
    end as experience_group,
    from (
        select
            *,
            lower(concat(coalesce(title, ''), ' ', coalesce(description, ''))) as experience_text
        from joined
    )
)

select *
from experience_grouped