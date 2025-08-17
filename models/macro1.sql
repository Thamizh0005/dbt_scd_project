{% macro scd2_plus_build_table_sql(config, sql, create_flg=true) %}

    {% set now = modules.datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S") %}
    {% set unique_key = config['unique_key'] %}
    {% set updated_at = config['updated_at'] %}
    {% set loaded_at = config['loaded_at']|default(updated_at, true) %}
    {% set check_cols = config['check_cols'] %}
    {% set punch_thru_cols = config['punch_thru_cols'] %}
    {% set update_cols = config['update_cols'] %}
    {% set loaddate = config['loaddate']|default(now, true) %}
    {% set scd_id_col_name = config['scd_id_col_name']|default('scd_id', true) %}
    {% set scd_valid_from_col_name = config['scd_valid_from_col_name']|default('valid_from', true) %}
    {% set scd_valid_to_col_name = config['scd_valid_to_col_name']|default('valid_to', true) %}
    {% set scd_curr_fl_col_name = config['scd_curr_fl_col_name']|default('curr_fl', true) %}
    {% set scd_record_version_col_name = config['scd_record_version_col_name']|default('record_version', true) %}
    {% set scd_loaddate_col_name = config['scd_loaddate_col_name']|default('loaddate', true) %}
    {% set scd_updatedate_col_name = config['scd_updatedate_col_name']|default('updatedate', true) %}
    {% set scd_valid_from_min_date = config['scd_valid_from_min_date']|default('9999-12-31', true) %}
    {% set scd_valid_to_max_date = config['scd_valid_to_max_date']|default('1900-01-01', true) %}
    {% set scd_id_expr = snapshot_hash_arguments([unique_key, updated_at]) %}
    {% set scd_hash_expr = snapshot_hash_arguments(check_cols) %}




    with sbq as 
    (	

     /*original model select*/
     {{ sql }}

    ) 
    ,dedup_data as
    (
     /*Records with the same unique_key and updated_at but older loaded_at will take precedence (rn=1) when duplicates are present in the same bach*/
     /*Random record is loaded if there are few records with the same unique_key,updated_at and loaded_at. */
     select
      *,
      row_number() over(partition by {{ unique_key }},{{ updated_at }} order by {{ loaded_at }} desc) rn
     from sbq
    )
    ,raw_data as 
    (
      /*hash value for all columns where we need to track changes*/
      /*service scd columns which depends on raw data */
      select 
        *,
       {{ scd_hash_expr }} as scd_hash,
       {{ scd_id_expr }} as {{ scd_id_col_name }},        
       {{ updated_at }} as  {{ scd_valid_from_col_name }}
    from dedup_data
    where dedup_data.rn=1
    )    
    ,int_data as 
    (
      /*previous scd_hash*/
      select
       *,
       /*for Update cols: Need a value from the next record even if it is not included in the final dim */
      {% for c in update_cols %} 
       last_value({{ c }}) over(partition by {{ unique_key }}, scd_hash order by {{ updated_at }} rows between unbounded preceding and unbounded following) as last_{{ c }} ,
      {% endfor %}
       lag(scd_hash) over(partition by {{ unique_key }} order by {{ updated_at }}) prev_scd_hash,
       lead(scd_hash) over(partition by {{ unique_key }} order by {{ updated_at }}) next_scd_hash
      from raw_data
    )
    ,data as 
    (
      select
       {{ scd_id_col_name }},  
       {{ scd_valid_from_col_name }},
       {{ unique_key }},
       /* check cols - Kimball Type II) setting: A new dimension record version is inserted*/
      {% for c in check_cols %} 
       {{ c }}, 
      {% endfor %}
       /* Punch through cols - (Kimbal Type I) setting: These attributes in all the dimension record versions are updated*/
      {% for c in punch_thru_cols %} 
       last_value({{ c }}) over(partition by {{ unique_key }} order by {{ scd_valid_from_col_name }} rows between unbounded preceding and unbounded following) as {{ c }}, 
      {% endfor %}
       /*Update cols - These attributes in the last dimension record version are updated.*/
      {% for c in update_cols %} 
       case 
         when next_scd_hash=scd_hash then last_{{ c }}
         else {{ c }}
       end as {{ c }}, 
      {% endfor %}
       scd_hash,
       prev_scd_hash,
       next_scd_hash
       from int_data
    )
    ,final_data as
    (  
      select
       {{ scd_id_col_name }},  
       {{ scd_valid_from_col_name }},
       coalesce(lead({{ scd_valid_from_col_name }}) over(partition by {{ unique_key }} order by {{ scd_valid_from_col_name }}), cast(case when '{{ scd_valid_to_max_date }}'='1900-01-01' then null else '{{ scd_valid_to_max_date }}' end as timestamp)) as {{ scd_valid_to_col_name }},
       row_number() over(partition by {{ unique_key }} order by {{ scd_valid_from_col_name }}) as {{ scd_record_version_col_name }},
       {{ unique_key }},
      {% for c in check_cols %} 
       {{ c }}, 
      {% endfor %}
      {% for c in punch_thru_cols %} 
       {{ c }},
      {% endfor %}
      {% for c in update_cols %} 
       {{ c }},
      {% endfor %}       
       cast('{{ loaddate }}' as timestamp) as    {{ scd_loaddate_col_name }},
       cast('{{ loaddate }}' as timestamp) as    {{ scd_updatedate_col_name }},
       scd_hash
      from data
      where coalesce(prev_scd_hash,'~')<>scd_hash
    )
      select
       {{ scd_id_col_name }}::varchar(50) as {{ scd_id_col_name }},
    
    {# The query is used in "create table as select..." and "insert/update" in an existing table #}
    {# scd_valid_from_min_date should be used (if configured) only in "create table as select.."#}

    {% if create_flg %}  

       case
        when {{ scd_record_version_col_name }}=1 then
         cast(case when '{{ scd_valid_from_min_date }}'='9999-12-31' then {{ scd_valid_from_col_name }} else '{{ scd_valid_from_min_date }}' end as timestamp)
        else cast({{ scd_valid_from_col_name }} as timestamp)
       end as {{ scd_valid_from_col_name }},

    {% else %}

        cast({{ scd_valid_from_col_name }} as timestamp) as {{ scd_valid_from_col_name }},

    {% endif %}

       {{ scd_valid_to_col_name }},
       case
        when {{ scd_valid_to_col_name }} is null or {{ scd_valid_to_col_name }} = '9999-12-31'
        then 'Y' else 'N'
        end as {{ scd_curr_fl_col_name }},
       {{ scd_record_version_col_name }}::integer as {{ scd_record_version_col_name }},
       {{ unique_key }},
      {% for c in check_cols %} 
       {{ c }}, 
      {% endfor %}
      {% for c in punch_thru_cols %} 
       {{ c }},
      {% endfor %}
      {% for c in update_cols %} 
       {{ c }},
      {% endfor %}       
       cast('{{ loaddate }}' as timestamp) as    {{ scd_loaddate_col_name }},
       cast('{{ loaddate }}' as timestamp) as    {{ scd_updatedate_col_name }},
       scd_hash::varchar(50) as scd_hash
      from final_data
    /*final query - only rows with a change in scd_hash*/

{% endmacro %}