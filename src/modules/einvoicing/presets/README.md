# Slovenská eFaktúra

## Prvé nastavenie

1. Vyberte profil a v jeho moduloch zapnite eFaktúru a XML. Otvorte **eFaktúra → Pripravené nastavenia**.
2. Pre profil zvoľte jednu šablónu. **Typst (PDF)** potrebuje Typst aj na počítači, na ktorom budete vystavovať doklady. Použite rovnakú verziu ako pri inštalácii šablóny. **Text (TXT)** vykreslí server. Ak už profil používa modul dokumentov, vyberte zodpovedajúcu šablónu.
3. Kliknite na **Použiť**. Nastavenie pridá tabuľky, výpočet DPH, šablónu, mapovania XML a doručovacie kanály. Existujúce zákazky ani tovar sa tým neskopírujú.
4. V tabuľke `einvoice_sellers` vytvorte záznam dodávateľa. Vyplňte obchodné meno, adresu, identifikátory, kategóriu DPH a platobné údaje. V tabuľke `sadzby_dph` skontrolujte sadzby a dátumy platnosti.
5. V časti **eFaktúra** nastavte poskytovateľa, adresu služby, identifikátor účastníka a poverenia pre každý používaný kanál. Pre faktúry a opravné faktúry použite **eFaktúra**, pre dobropisy **eFaktúra (381)**. Overte príjemcu a prostredie poskytovateľa. Kanály nastavte pred vystavením, pretože vystavená verzia si uchová cieľ doručenia.

## Prepojenie s ERP

Najprv nastavte prepojenia, až potom zadávajte faktúry. Priamy LOOKUP pre existujúci stĺpec je možný v prázdnej tabuľke. COPIED s možnosťou ručnej zmeny zachová aj skôr zadané hodnoty. Typy stĺpcov a meny musia súhlasiť.

1. V tabuľke `einvoices` otvorte **Upraviť stĺpce → Pridať stĺpce**. Pridajte stĺpec `Customer` ako prepojenie LOOKUP na vlastnú tabuľku odberateľov a uložte ho.
2. V rovnakom okne vyberte **Hodnota z prepojenia**. Ako názov použite presne `Buyer name`, vyberte `Customer`, zdrojový stĺpec s názvom firmy a LOOKUP. Uložte. Tým zachováte pôvodný stĺpec aj jeho väzby na vzhľad a XML. Rovnako môžete pripojiť napríklad `Buyer street` a `Buyer city`.
3. V `einvoice_lines` pridajte prepojenie `Product` na `Tovar` v režime COPIED. Pridajte **Hodnota z prepojenia** s názvom `Unit price`, zvoľte cenu bez DPH v EUR, COPIED a možnosť ručnej zmeny. Cenu tak zachováte aj po úprave cenníka. Rovnako môžete nastaviť `VAT rate` z číselného stĺpca so sadzbou v percentách.
4. Pre vstupy skriptov, napríklad jednotkovú cenu, množstvo alebo DIČ odberateľa, používajte COPIED s možnosťou ručnej zmeny. Vypočítané stĺpce ako `Line amount` a celkové sumy ponechajte výpočtu. Bežné prepojenie na `Zákazka` alebo `Tovar` ponechá tieto záznamy samostatné. Vlastníkom riadkov faktúry je faktúra cez `Invoice`.

## Vystavenie a odoslanie

1. V `einvoices` vytvorte faktúru. Zadajte vlastné číslo, typ `380`, dodávateľa, odberateľa, dátumy, spôsob platby a referenciu odberateľa alebo objednávky.
2. V `einvoice_lines` vyberte faktúru, zadajte číslo riadka, položku, množstvo, jednotku, cenu bez DPH a sadzbu. Napríklad dve položky po 10,00 EUR pri 23 % majú spolu základ 20,00 EUR, daň 4,60 EUR a sumu na úhradu 24,60 EUR. Skontrolujte rozpis v `einvoice_vat`. Nastavenie je pre EUR. Pri zľave použite dohodnutú jednotkovú cenu po zľave. Samostatnú zľavu na celý doklad ani zálohy toto nastavenie nepočíta.
3. Otvorte **Dokumenty → Koncepty** a skontrolujte náhľad. V **Dokumenty → Šablóny** môžete upraviť vzhľad a použiť novú verziu šablóny. Ponechajte väzby polí pre XML aj vtedy, keď ich v šablóne nezobrazujete.
4. Vyberte **XML faktúry**, skontrolujte kanál, XML a výsledky kontroly. Kliknite na **Vystaviť s XML**. Vystavená verzia si zachová údaje, vzhľad, výstup a XML. Záznam a jeho podriadené riadky sa zamknú. Ďalší pripravený dokument, napríklad dodací list, môže použiť zamknuté údaje.
5. Ak pred odoslaním zistíte chybu, na zázname vyberte **Odomknúť**. Pre načítanie aktuálnych hodnôt použite aj **Obnoviť prepojenia LOOKUP**. Upravte údaje a vystavte novú verziu. Staršiu verziu nemožno odoslať, ak existuje novší koncept.
6. Otvorte vystavenú verziu, zvoľte **Odoslať XML** a potvrďte firmu a príjemcu. Kým výsledok nie je istý, skontrolujte stav zásielky u poskytovateľa. Po potvrdenom odoslaní sa záznam natrvalo zapečatí.

## Dobropis alebo opravná faktúra

Vytvorte v `einvoices` samostatný záznam s vlastným číslom. Vyplňte `Original invoice number` a `Original issue date` podľa pôvodnej faktúry typu `380` s rovnakým dodávateľom a odberateľom. Kompress musí vedieť jednoznačne nájsť pôvodnú faktúru v tomto profile.

- Pri dobropise zadajte typ `381`, riadky dobropisu a vyberte kanál **eFaktúra (381)**.
- Pri nefinančnej oprave zadajte typ `384`, zachovajte pôvodné finančné údaje a použite kanál **eFaktúra**. Skontrolujte a potvrďte rozdiely oproti pôvodnej faktúre.

Každý nový doklad skontrolujte, vystavte a odošlite samostatne.
