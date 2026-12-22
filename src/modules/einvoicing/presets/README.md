# Slovenská eFaktúra

## Prvé nastavenie

1. Vyberte profil a v jeho moduloch zapnite eFaktúru a XML. Otvorte **eFaktúra → Pripravené nastavenia**.
2. Pre profil zvoľte jednu šablónu. **Typst (PDF)** potrebuje Typst aj na počítači, na ktorom budete vystavovať doklady. Použite rovnakú verziu ako pri inštalácii šablóny. **Text (TXT)** vykreslí server. Ak už profil používa modul dokumentov, vyberte zodpovedajúcu šablónu.
3. Kliknite na **Použiť** a vyberte zdroj riadkov podľa postupu nižšie. Nastavenie pridá výpočet DPH, šablóny, mapovania XML a doručovací kanál.
4. V tabuľke `einvoice_sellers` vytvorte záznam dodávateľa. Vyplňte obchodné meno, adresu, identifikátory, kategóriu DPH a platobné údaje. V tabuľke `sadzby_dph` skontrolujte sadzby a dátumy platnosti.
5. Na kanáli **eFaktúra** nastavte poskytovateľa, adresu služby, identifikátor účastníka a poverenia raz. Overte príjemcu a prostredie poskytovateľa pred vystavením. Kanál používa pre faktúry a opravné faktúry mapovanie **Peppol invoice**, pre dobropisy **Peppol credit note**. Pri spoločnej tabuľke rozhoduje kód typu dokladu. Dobropisy môžu mať aj vlastnú tabuľku.

## Prepojenie s ERP

1. V poli **Riadky faktúry** vyberte **Moja tabuľka**. Zvoľte tabuľku s položkami, napríklad `Tovar`, a jej prepojenie na zákazku, napríklad `Zákazka` na tabuľku `Zakazky`.
2. Skontrolujte položku, množstvo, jednotku, jednotkovú cenu bez DPH, sumu riadka bez DPH, sadzbu v percentách a kategóriu DPH. Obe sumy musia byť v EUR. V zdrojovej tabuľke nastavte zaokrúhľovanie sumy riadka na centy. Bez stĺpca s číslom sa riadky očíslujú samy, bez stĺpca s kódom jednotky sa v XML použije `C62`. Kategóriu DPH vypĺňajte iba pri nulovej sadzbe, prázdna znamená bežnú sadzbu `S`. Ak stĺpec na kategóriu nemáte, nechajte ho pri použití nastavenia vytvoriť.
3. Vyberte, ktoré údaje odberateľa a číslo objednávky sa majú načítať zo zákazky. Môžete použiť aj hodnoty LOOKUP z prepojeného odberateľa. Ak prepojíte DIČ, vyberte aj elektronickú adresu alebo ju zadajte na faktúre. Kliknite na **Použiť**.

Ak položky zadávate priamo k faktúre, ponechajte **Vlastná tabuľka faktúr**. Riadky potom pridávajte do `einvoice_lines` cez prepojenie `Invoice`.

## Vystavenie a odoslanie

1. V `einvoices` vytvorte faktúru. Zadajte číslo a dátumy, vyberte zákazku a skontrolujte dodávateľa, typ `380`, spôsob platby a referenciu odberateľa alebo objednávky. Riadky zákazky sa načítajú automaticky. Pri vytvorení ďalšej faktúry z predchádzajúcej sa prevezme dodávateľ a spôsob platby.
2. V **Dokumenty → Koncepty** otvorte **Skontrolovať doklad**. Skontrolujte náhľad, rozpis DPH, kanál a XML. DPH sa zaokrúhli raz zo súčtu základov v každej skupine podľa kategórie a sadzby. Pri nulovej sadzbe uveďte správnu kategóriu. Ak poskytovateľ nie je dostupný, doklad môžete vystaviť. Pred odoslaním musí kontrola prejsť.
3. Vyberte **Vystaviť doklad**. Ak sa údaje medzitým zmenili, skontrolujte aktualizovaný koncept. Vystavením sa faktúra zamkne a uložia sa verzie zdrojových záznamov, šablóna, výstup, mapovanie a XML. Zákazku aj tovar môžete ďalej upravovať bez zmeny vystavenej faktúry.
4. Ak pred odoslaním zistíte chybu, odomknite faktúru, opravte údaje a znova ju skontrolujte a vystavte.
5. Na vystavenej verzii vyberte **Odoslať doklad** a potvrďte príjemcu. Server zisťuje stav zásielky u poskytovateľa. Po potvrdení prenosu sa faktúra natrvalo zapečatí a XML aj výstup sa automaticky uložia do zákonného archívu.

## Dobropis alebo opravná faktúra

Na odoslanej faktúre typu `380` vyberte **Vytvoriť dobropis**. Dobropis typu `381` dostane údaje z vystavenej verzie faktúry, odkaz na pôvodnú faktúru a vlastné riadky. Pri voľbe **Moja tabuľka** nájdete dobropis v `credit_notes` a jeho riadky v `credit_note_lines`. Doplňte nové číslo a skontrolujte dátum. Pri čiastočnom dobropise znížte množstvá alebo odstráňte riadky. Sumy ponechajte kladné. Súčet dobropisov nesmie presiahnuť sumu faktúry.

Pri nefinančnej oprave vytvorte v `einvoices` nový záznam typu `384` s vlastným číslom. Vyplňte `Original invoice number` a `Original issue date`. Zachovajte pôvodné finančné údaje a potvrďte rozdiely oproti pôvodnej faktúre.

Každý nový doklad skontrolujte, vystavte a odošlite samostatne.
