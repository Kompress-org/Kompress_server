def pad2: tostring | if length < 2 then "0" + . else . end;
def date_for($i; $salt):
  "2026-" + ((1 + (($i + $salt) % 8)) | pad2) + "-" + ((1 + (($i * 7 + $salt) % 28)) | pad2);
def date_after($i; $salt; $days):
  (date_for($i; $salt) | strptime("%Y-%m-%d") | mktime) + ($days * 86400) | strftime("%Y-%m-%d");
def money($cents): ($cents / 100 | tostring);
def pick($values; $i; $salt): $values[(($i * 17 + $seed * 13 + $salt) % ($values | length))];
def company($i):
  (pick(["Tatra", "Danube", "Orava", "Liptov", "Karpaty", "Vah", "Zemplin", "Nitra", "Gemer", "Spis"]; $i; 3)) + " " +
  (pick(["Engineering", "Logistics", "Foods", "Systems", "Trade", "Manufacturing", "Energy", "Services"]; $i; 11)) +
  (if ($i % 3) == 0 then ", a.s." else ", s.r.o." end);
def city($i): pick(["Bratislava", "Kosice", "Zilina", "Nitra", "Trnava", "Presov", "Banska Bystrica", "Trencin", "Poprad", "Martin"]; $i; 19);
def street($i): pick(["Hlavna", "Dlha", "Priemyselna", "Mlynska", "Namestie slobody", "Ruzova", "Karpatska", "Sturova"]; $i; 23) + " " + (1 + (($i * 29) % 189) | tostring);
def first_name($i): pick(["Martin", "Peter", "Jan", "Tomas", "Marek", "Lucia", "Zuzana", "Katarina", "Veronika", "Jana"]; $i; 31);
def last_name($i): pick(["Novak", "Horvath", "Kovac", "Varga", "Toth", "Nagy", "Balaz", "Kral", "Urban", "Molnar"]; $i; 37);
def product_name($i):
  pick(["Steel bracket", "Control module", "Bearing set", "Cable assembly", "Hydraulic valve", "Sensor unit", "Safety cover", "Drive belt", "Filter cartridge", "Mounting plate"]; $i; 41)
  + " " + (100 + (($i * 43) % 900) | tostring);

if $table == "accounts" then
  [range(1; $n + 1) as $i |
    {data:{
      account:(if $i <= ($n / 2) then "1000/" else "6000/" end) + ($i | tostring),
      label:(if $i <= ($n / 2) then "Asset account " else "Expense and revenue account " end) + ($i | tostring),
      category:(if $i <= ($n / 2) then pick(["cash", "bank", "receivable", "inventory"]; $i; 1) else pick(["sales", "materials", "services", "overhead"]; $i; 2) end),
      active:($i % 17 != 0)
    }}]
elif $table == "customers" then
  [range(1; $n + 1) as $i |
    {data:{customer_code:("C-" + (10000 + $i | tostring)),name:company($i),
      email:("billing" + ($i | tostring) + "@customer.example"),phone:("+421 9" + (10000000 + (($i * 7919) % 89999999) | tostring)),
      vat_id:("SK" + (2026000000 + $i | tostring)),address:(street($i) + ", " + city($i)),city:city($i),
      country:pick(["Slovakia", "Slovakia", "Slovakia", "Czechia", "Austria", "Poland", "Hungary"]; $i; 4),
      credit_limit:money(500000 + (($i * 17777) % 9500000)),status:pick(["active", "active", "active", "on_hold", "prospect"]; $i; 7)}}]
elif $table == "suppliers" then
  [range(1; $n + 1) as $i |
    {data:{supplier_code:("S-" + (20000 + $i | tostring)),name:(company($i + 101) + " Supply"),
      email:("orders" + ($i | tostring) + "@supplier.example"),phone:("+421 2 " + (100000 + (($i * 3571) % 899999) | tostring)),
      vat_id:("SK" + (2126000000 + $i | tostring)),city:city($i + 3),
      country:pick(["Slovakia", "Czechia", "Germany", "Austria", "Poland"]; $i; 8),
      payment_terms_days:pick([7,14,21,30,45,60]; $i; 9),status:pick(["approved", "approved", "approved", "review", "inactive"]; $i; 10)}}]
elif $table == "products" then
  [range(1; $n + 1) as $i |
    (500 + (($i * 237 + $seed) % 45000)) as $cost |
    {data:{sku:("SKU-" + (300000 + $i | tostring)),name:product_name($i),
      category:pick(["Components", "Electrical", "Hydraulics", "Safety", "Consumables", "Tooling"]; $i; 12),
      unit:pick(["pcs", "pcs", "set", "kg", "m"]; $i; 13),unit_price:money(($cost * 145 / 100 | floor)),cost_price:money($cost),
      tax_rate:pick([23,23,23,19,5]; $i; 14),stock_quantity:(5 + (($i * 67 + $seed) % 900)),
      reorder_level:(5 + (($i * 11) % 80)),active:($i % 29 != 0)}}]
elif $table == "warehouses" then
  [range(1; $n + 1) as $i |
    {data:{warehouse_code:("WH-" + (100 + $i | tostring)),name:(city($i) + " depot " + ($i | tostring)),
      address:street($i + 7),city:city($i),manager:(first_name($i) + " " + last_name($i)),active:($i % 19 != 0)}}]
elif $table == "employees" then
  [range(1; $n + 1) as $i |
    {data:{employee_number:("E-" + (1000 + $i | tostring)),first_name:first_name($i),last_name:last_name($i),
      department:pick(["Sales", "Purchasing", "Finance", "Warehouse", "Production", "Management", "IT"]; $i; 16),
      email:((first_name($i) | ascii_downcase) + "." + (last_name($i) | ascii_downcase) + ($i | tostring) + "@kompress-demo.example"),
      hired_on:date_for($i; 17),monthly_salary:money(125000 + (($i * 8317) % 395000)),active:($i % 23 != 0)}}]
elif $table == "sales_orders" then
  [range(1; $n + 1) as $i |
    {data:{order_number:("SO-2026-" + (10000 + $i | tostring)),customer:(1 + (($i * 29 + $seed) % $customers)),
      salesperson:(1 + (($i * 7 + $seed) % $employees)),ordered_on:date_for($i; 2),requested_delivery:date_after($i; 2; 9),
      status:pick(["draft", "confirmed", "picking", "shipped", "completed", "cancelled"]; $i; 18),
      total:money(15000 + (($i * 13991 + $seed) % 780000)),currency:pick(["EUR", "EUR", "EUR", "CZK", "USD"]; $i; 20),
      notes:pick(["Standard delivery", "Customer priority", "Call before delivery", "Partial shipment allowed", "Export documents required"]; $i; 21)}}]
elif $table == "purchase_orders" then
  [range(1; $n + 1) as $i |
    {data:{order_number:("PO-2026-" + (20000 + $i | tostring)),supplier:(1 + (($i * 31 + $seed) % $suppliers)),
      buyer:(1 + (($i * 13 + $seed) % $employees)),ordered_on:date_for($i; 5),expected_on:date_after($i; 5; 12),
      status:pick(["requested", "approved", "ordered", "part_received", "received", "cancelled"]; $i; 22),
      total:money(22000 + (($i * 18413 + $seed) % 990000)),currency:pick(["EUR", "EUR", "CZK", "USD", "GBP"]; $i; 24)}}]
elif $table == "inventory_movements" then
  [range(1; $n + 1) as $i |
    {data:{reference:("MOV-2026-" + (30000 + $i | tostring)),product:(1 + (($i * 37 + $seed) % $products)),
      warehouse:(1 + (($i * 11 + $seed) % $warehouses)),movement_date:date_for($i; 7),
      movement_type:pick(["receipt", "issue", "transfer_in", "transfer_out", "adjustment"]; $i; 25),
      quantity:(1 + (($i * 19) % 85)),unit_cost:money(300 + (($i * 3137) % 40000)),lot_number:("LOT-" + (600000 + (($i * 97) % 99999) | tostring))}}]
elif $table == "payments" then
  [range(1; $n + 1) as $i |
    {data:{payment_number:("PAY-2026-" + (40000 + $i | tostring)),customer:(1 + (($i * 41 + $seed) % $customers)),
      invoice_number:("FV-2026-" + (50000 + (1 + (($i * 17) % $invoices)) | tostring)),paid_on:date_for($i; 9),
      amount:money(8000 + (($i * 12763 + $seed) % 690000)),method:pick(["bank_transfer", "bank_transfer", "card", "cash", "direct_debit"]; $i; 26),
      status:pick(["matched", "matched", "matched", "unmatched", "reversed"]; $i; 27),bank_reference:("BANK-" + (70000000 + $i * 131 | tostring))}}]
elif $table == "transactions" then
  [range(1; $n + 1) as $i |
    {data:{reference:("TX-2026-" + (90000 + $i | tostring)),transaction_date:date_for($i; 10),
      description:pick(["Customer receipt", "Supplier payment", "Bank fee", "Card settlement", "Payroll transfer", "Tax payment", "Foreign exchange settlement"]; $i; 32),
      amount:money(1500 + (($i * 10709 + $seed) % 880000)),status:pick(["booked", "booked", "pending", "reconciled", "rejected"]; $i; 33)}}]
elif $table == "sales_invoices" then
  [range(1; $n + 1) as $i |
    (10000 + (($i * 15401 + $seed) % 640000)) as $net |
    (($net * 23 / 100) | floor) as $tax |
    {data:{number:("FV-2026-" + (50000 + $i | tostring)),customer:(1 + (($i * 43 + $seed) % $customers)),
      customer_name:company(1 + (($i * 43 + $seed) % $customers)),customer_address:(street($i) + ", " + city($i)),
      customer_vat_id:("SK" + (2026000000 + (1 + (($i * 43 + $seed) % $customers)) | tostring)),
      issued_at:date_for($i; 12),due_at:date_after($i; 12; 14),subtotal:money($net),tax_total:money($tax),total:money($net + $tax),
      currency:"EUR",status:pick(["draft", "issued", "sent", "overdue", "paid", "paid"]; $i; 28),payment_reference:(202650000 + $i | tostring)}}]
elif $table == "sales_invoices_items" then
  [range(1; $n + 1) as $i |
    (1 + (($i * 47 + $seed) % 18)) as $qty |
    (700 + (($i * 3911 + $seed) % 36000)) as $price |
    {data:{sales_invoices:(1 + (($i - 1) % $invoices)),product:(1 + (($i * 53 + $seed) % $products)),
      description:product_name(1 + (($i * 53 + $seed) % $products)),quantity:$qty,unit:pick(["pcs", "pcs", "set", "kg", "m"]; $i; 29),
      unit_price:money($price),tax_rate:23,line_total:money($qty * $price)}}]
elif $table == "purchase_invoices" then
  [range(1; $n + 1) as $i |
    (8000 + (($i * 13007 + $seed) % 720000)) as $net |
    (($net * 23 / 100) | floor) as $tax |
    (1 + (($i * 59 + $seed) % $suppliers)) as $supplier_id |
    {data:{number:("PF-2026-" + (60000 + $i | tostring)),supplier:$supplier_id,
      supplier_name:(company($supplier_id + 101) + " Supply"),supplier_vat_id:("SK" + (2126000000 + $supplier_id | tostring)),
      received_at:date_for($i; 14),due_at:date_after($i; 14; 21),subtotal:money($net),tax_total:money($tax),
      total:money($net + $tax),currency:"EUR",status:pick(["received", "approved", "due", "paid", "paid", "disputed"]; $i; 34)}}]
elif $table == "purchase_invoices_items" then
  [range(1; $n + 1) as $i |
    (1 + (($i * 61 + $seed) % 24)) as $qty |
    (500 + (($i * 2593 + $seed) % 42000)) as $price |
    {data:{purchase_invoices:(1 + (($i - 1) % $purchase_invoices)),product:(1 + (($i * 67 + $seed) % $products)),
      description:product_name(1 + (($i * 67 + $seed) % $products)),quantity:$qty,unit:pick(["pcs", "pcs", "set", "kg", "m"]; $i; 35),
      unit_price:money($price),tax_rate:23,line_total:money($qty * $price)}}]
elif $table == "journal_entries" then
  [range(1; $n + 1) as $i |
    ((($i + 1) / 2) | floor) as $journal |
    (9000 + (($journal * 1009 + $seed) % 390000)) as $amount |
    {data:({name:("J" + (100000 + $journal | tostring)),tax_point_date:date_for($journal; 13),
      account:(if ($i % 2) == 1 then "1000/" + (1 + (($journal * 7) % ($accounts / 2)) | tostring)
               else "6000/" + (($accounts / 2) + 1 + (($journal * 11) % ($accounts / 2)) | tostring) end),
      document_type:pick(["sales_invoice", "purchase_invoice", "payment", "inventory", "payroll"]; $journal; 30),
      document_number:("DOC-2026-" + (80000 + $journal | tostring)),note:("Automatically generated posting " + ($journal | tostring))}
      + if ($i % 2) == 1 then {debit:money($amount)} else {credit:money($amount)} end)}]
else error("Unsupported simulation2 table: " + $table)
end
