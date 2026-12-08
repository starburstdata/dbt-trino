{% materialization unit, adapter='trino' %}
  {#-- The default unit materialization creates its temp table with a plain create table and
       drops it after the test query, so a run that fails in between leaves the table behind
       and every later run fails with TABLE_ALREADY_EXISTS. Drop a leftover temp table first,
       like the table and incremental materializations do. --#}
  {%- set temp_relation = make_temp_relation(this.incorporate(type='table')) -%}
  {% do adapter.drop_relation(temp_relation) %}
  {{ return(materialization_unit_default()) }}
{% endmaterialization %}
