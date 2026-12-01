/* GX-002 probe: monthly_regulatory_reporting Step 2 shape. A grouped query whose ORDER BY
   ranks a `calculated` CASE column. SAS 9.4 sorts by the rank: Current, 1-29, 30-59.
   Query 1 is the plain (ungrouped) control. */
data WORK._P; input K $ D; datalines;
A 45
A 0
A 10
A 0
;
run;
proc sql;
  create table WORK._O1 as
  select K, case when D = 0 then 'Current' when D between 1 and 29 then '1-29' else '30-59' end as BKT
  from WORK._P
  order by K, case when calculated BKT = 'Current' then 0 when calculated BKT = '1-29' then 1 else 2 end;
  create table WORK._O2 as
  select K, case when D = 0 then 'Current' when D between 1 and 29 then '1-29' else '30-59' end as BKT,
         count(*) as N
  from WORK._P
  group by 1, 2
  order by K, case when calculated BKT = 'Current' then 0 when calculated BKT = '1-29' then 1 else 2 end;
quit;
data _null_; set WORK._O1; put "PROBE ungrouped " _n_= BKT=; run;
data _null_; set WORK._O2; put "PROBE grouped " _n_= BKT= N=; run;
