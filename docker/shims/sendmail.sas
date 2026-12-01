/* Container stand-in for Macro/sendmail.sas: the container has no SMTP relay,
   so the notification is written to the log instead of being sent. Same
   signature as the production macro; extra parameters are accepted and ignored. */
%macro sendmail(to=, cc=, from=, subject=, body=, data=, attach=, metadata=, type=, importance=);
  %put NOTE: [sendmail suppressed] to=&to subject=%superq(subject);
%mend sendmail;
