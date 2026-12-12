# Completed daily Price Context audit

Strategy finding `AUD-01a26b6b-61d9-7cc0-ac55-ba73ac152791` reproduced a
post-close Price Context artifact assembled from a stored pre-close sample.
The artifact timestamp described assembly and the unqualified storage read
discarded the original bar receipt. That let the same forming candle enter
realized volatility once its calendar date counted as completed.

The price-history store now applies the scheduled session close and original
row receipt before admitting the bar to a completed-window read. Raw range
reads and portable capture preserve original evidence. Reconciliation freezes
the latest completed session when it starts, retains the acquisition clock
as recorded at provider return, and never promotes a forming candle across
the close. An earlier sync cannot defer the first post-close reconciliation.
A later provider response containing no final bar leaves the prior verified
session in place with its original date. Provider reporting lag and unusual
exchange closures outside the regular calendar remain separate considerations.

The supplied regression tests cover the exact standalone artifact path with
a current timestamp and a legacy interim bar, regular and early closes, a
holiday boundary, refresh, reacquisition across the close, an explicit
historical receipt cutoff, and raw inspection of the stored provisional bar.
