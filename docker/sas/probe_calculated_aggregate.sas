/* OpenSAS defect probe (GX-001): CALCULATED <summary column> inside a CASE in a
   grouped PROC SQL query. SAS 9.4 resolves CALCULATED NPL to the group summary
   (COV=15 for g=A); OpenSAS evaluates it as 0. Expected SAS 9.4 output:
   PROBE g=A SA=30 NPL=200 COV=15 / PROBE g=B SA=12 NPL=0 COV=0 */
data work.t; input g $ a b x; datalines;
A 10 100 0
A 20 200 95
B 5 50 0
B 7 70 0
;
run;
proc sql;
  create table work.o as select g, sum(a) as SA,
    sum(case when x >= 90 then b else 0 end) as NPL,
    case when calculated NPL > 0 then sum(a) / calculated NPL * 100 else 0 end as COV
  from work.t group by g;
quit;
data _null_; set work.o; put 'PROBE ' g= SA= NPL= COV=; run;
