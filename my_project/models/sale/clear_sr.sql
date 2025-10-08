/* {{ source('sap', 'oinv') }} */
/* {{ ref('sales_line_items') }} */


select OINV.* EXCLUDE (DISCPRCNT),
    sales_line_items.* EXCLUDE (database, docentry)
from raw.OINV
join s_sale.sales_line_items on oinv.docentry = sales_line_items.docentry
-- join s.test on OINV.database=test.database