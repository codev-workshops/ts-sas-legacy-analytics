/* Phase 2 reference: SAS behaviour of the data-processing macros in Macro/.
   OpenSAS cannot run the macros themselves (their %parmv calls use
   %if (&_val = 0 1), which OpenSAS rejects), so this runs the SAS step each
   macro wraps on fixed sample data and exports the results:
     %transpose -> PROC TRANSPOSE        macros__transpose_{by,id,all}.csv
     %nobs / %empty -> SQL count(*)      macros__counts.csv
     %kill -> PROC DATASETS delete/save  macros__kill.csv
     %get_dups (PROC=SQL)                macros__dups.csv
     %varlist / %varexist                macros__columns.csv
     %IsNum (macro body)                 macros__isnum.csv                  */
%let GOLDEN_ROOT = &DATA_ROOT/golden;

data work.long;
  length id $4 grp $2;
  input id $ grp $ v1 v2 v3;
  datalines;
a G1 1 2 .
a G2 3 4 5
b G1 6 . 7
c G3 8 9 10
c G3 8 9 11
;
run;
data work.empty; set work.long; stop; run;

proc sort data=work.long out=work.long_s; by id; run;
proc transpose data=work.long_s out=work.t_by; by id; var v1 v2; run;
proc transpose data=work.long_s(where=(grp ne 'G3')) out=work.t_id prefix=val_; by id; var v1; id grp; run;
proc transpose data=work.long out=work.t_all; run;

%macro cnt(label, ds, where=1);
  proc sql noprint; select count(*) into :_n trimmed from &ds where &where; quit;
  data work._c; length probe $32; probe="&label"; nobs=&_n; empty=(&_n = 0); run;
  proc append base=work.counts data=work._c; run;
%mend;
%cnt(long, work.long)
%cnt(empty, work.empty)
%cnt(long_where_v3_gt_5, work.long, where=v3 > 5)
%cnt(long_where_none, work.long, where=grp = 'XX')

data work.k1 work.k2 work.k3; x=1; run;
proc datasets lib=work nolist; delete k1; quit;
data work.kill; length member $8; do member='K1','K2','K3'; exists=exist(cats('work.', member)); output; end; run;
proc datasets lib=work nolist; save long long_s empty t_by t_id t_all counts kill; quit;
data work._k; length member $8; do member='K2','K3','LONG'; exists=exist(cats('work.', member)); output; end; run;
data work.kill; set work.kill(in=a) work._k; length step $8; step=ifc(a, 'delete', 'save'); run;

proc sql;
  create table work.dups as
    select id, grp, count(*) as count from work.long
    group by id, grp having count(*) > 1;
quit;

proc sql;
  create table work.columns as
    select upcase(name) as name length=32, varnum, type, length
    from dictionary.columns where libname='WORK' and memname='LONG' order by varnum;
quit;

data work.isnum;
  length char $12;
  input char $char12.;
  __num__ = input(char,?? best32.);
  if (not missing(__num__)) then do;
     IsNum=1; IsNum2=1; IsInt=(int(__num__)=__num__); IsFloat=(abs(__num__-int(__num__)) gt 0);
     IsNotNeg=(__num__ ge 0); IsPos=(__num__ gt 0);
  end;
  else do;
     IsNum=0; IsNum2=(strip(char) in ('','.') or (.A le __num__ le .Z) or (__num__=._));
     IsInt=0; IsFloat=0; IsNotNeg=0; IsPos=0;
  end;
  drop __num__;
  datalines;
123
-4.5
0
 7
1e3
abc
.
12a

0.25
-0
;
run;

%macro out(ds, name);
  proc export data=work.&ds outfile="&GOLDEN_ROOT/macros__&name..csv" dbms=csv replace; run;
%mend;
%out(t_by, transpose_by) %out(t_id, transpose_id) %out(t_all, transpose_all)
%out(counts, counts) %out(kill, kill) %out(dups, dups) %out(columns, columns) %out(isnum, isnum)
