{% materialization unit, adapter='trino' %}
  {#-- Drop a temp table left behind by a failed run. Prevents subsequent runs from failing with TABLE_ALREADY_EXISTS errors. --#}
  {%- set temp_relation = make_temp_relation(this.incorporate(type='table')) -%}
  {% do adapter.drop_relation(temp_relation) %}
  {{ return(materialization_unit_default()) }}
{% endmaterialization %}
