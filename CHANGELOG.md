# Changelog / Journal des changements

## 0.1.0-alpha.7

### Français

- Le ZIP capture un instantané SQLite cohérent en mémoire. La collecte
  reprend après la capture et la rétention ne modifie plus le ZIP en cours.
- Le fichier unique et les pages séparées restent disponibles. Aucune
  migration, aucun moteur thermique ni pilotage.
- L’instantané ajoute une consommation temporaire de RAM. Prévoir une
  marge suffisante sur l’hôte ; les limites d’export restent applicables.

### English

- ZIP captures a consistent in-memory SQLite snapshot. Collection resumes
  after capture, and retention no longer changes the ZIP being generated.
- Single-file and paginated downloads remain available. No migration,
  thermal engine or equipment control.
- The snapshot temporarily uses additional RAM. Allow enough host
  headroom; export resource limits still apply.

## 0.1.0-alpha.6

### Français

- **Configurer → Exporter les données** : un clic sur le lien de téléchargement
  récupère un ZIP complet, désormais le mode par défaut. Choisir JSON ou CSV,
  une période ou tout l’historique disponible. Le ZIP découpe automatiquement
  les données et contient un manifeste avec compteurs et SHA‑256.
- Le fichier unique et les pages séparées restent disponibles. La
  pseudonymisation demeure activée par défaut, sans garantir l’anonymat.
  Ne pas partager les liens signés.
- Le ZIP exige un volume Linux compatible `O_TMPFILE`, assez d’espace et
  d’inodes libres. Une modification concurrente de l’historique peut
  nécessiter un nouvel essai. Complet ne signifie pas couverture continue.
- Aucune migration, aucun moteur thermique ni pilotage. Préversion passive.

### English

- **Configure → Export data**: click the download link to get one complete
  ZIP, now the default. Choose JSON or CSV, a date range or all available
  history. Data files are split automatically; the manifest lists row
  counts and SHA‑256 checksums.
- Single file and separate pages remain available. Pseudonymization is
  still enabled by default, but it does not guarantee anonymity. Do not
  share signed links.
- ZIP requires a Linux filesystem that supports `O_TMPFILE`, sufficient
  disk space and free inodes. If concurrent changes invalidate the export,
  start it again. Completeness does not mean continuous coverage.
- No migration, thermal engine or control. Passive prerelease.

## 0.1.0-alpha.5

### Français

- Disponibilité HA, fraîcheur du rapport et dernière valeur connue restent
  distinctes. Les températures ambiante et extérieure peuvent rester visibles
  pour contexte sans rapport frais ; une source indisponible reste indisponible.
  Les seuils restent réglables par source, et les autres signaux gardent leurs
  propres règles.
- Ni affichage, ni rejeu non probant, ni rechargement ne rajeunit une preuve.
  Une écriture HA attestée ne date pas la mesure physique. Le contexte
  affiché ne crée ni mesure historique ni couverture. Aucun changement de
  Zigbee2MQTT n’est requis.
- SIT passe de `helper` à `service` et apparaît dans Intégrations. La mise à
  niveau depuis alpha.4 conserve l’entrée, les identifiants et l’historique.
  Observer uniquement : aucune régulation ni commande d’équipement.
- Alpha expérimentale et strictement passive. Qualification sur données
  synthétiques en environnements isolés : Core 2026.11.3 a été testé avec
  les fixtures et dépendances de référence 2026.11.1. Aucun essai sur une
  image Home Assistant Container complète ni validation matérielle réelle
  de cette alpha. La recette réelle reste à effectuer après publication.

### English

- HA availability, report freshness and the last known value remain distinct.
  Room and outdoor temperatures may remain visible for context without a
  fresh report; unavailable sources stay unavailable. Thresholds remain
  configurable per source, and other signals keep their own policies.
- Display, unproven replays and reloads do not renew evidence. An attested HA
  write is not a physical measurement timestamp. Display context does not
  create historical measurements or coverage. No Zigbee2MQTT changes are required.
- SIT moves from `helper` to `service` and appears under Integrations.
  Upgrading from alpha.4 preserves the entry, identifiers and history.
  Observation only: no regulation or equipment commands.
- Experimental and strictly passive alpha. Qualification used synthetic
  data in isolated test environments: Core 2026.11.3 was tested with the
  2026.11.1 reference fixtures and dependencies. This alpha was not tested
  in a full Home Assistant Container image or validated on real equipment.
  Real-world acceptance testing remains to be done after publication.

## 0.1.0-alpha.4

- Macro-lot 01 : l’observateur distingue une nouvelle écriture HA à
  l’ouverture d’une liaison d’un rejeu. L’import conserve la distinction
  interrogé/committé lorsqu’une annulation survient après un lot de lignes.
  Export natif FR/EN par raccourci ou date/heure, avec fichier complet borné.
- Macro-lot 01: the observer distinguishes a new HA write at binding time
  from replay. Recorder import keeps queried and committed pages separate
  when cancellation follows a row batch. Native date/time and preset
  exports can download a bounded complete file.

- Alpha.4-A : le reçu de livraison HA ne parcourt plus les attributs étrangers
  et comptabilise son propre poids. Une consigne persistante peut être affichée
  sans rapport frais ni requalification de l’historique existant. Les
  livraisons malformées ou antidatées restent non qualifiables au rejeu.
  Le lien signé du formulaire s’ouvre dans un nouvel onglet.
- Alpha.4-A: delivery receipts no longer scan unrelated HA attributes and
  account for their own size. A persistent setpoint can be shown without a fresh
  report or reclassifying existing history. Malformed or backdated deliveries
  cannot qualify on replay. The signed form link opens in a new tab.

- Qualification isolée : backend Core 2026.11.1 et 2026.11.3, tests purs
  Python 3.13.5 et 3.14.10, Chromium FR/EN sur le runtime de l’image HA
  officielle et Hassfest officiel. Pas d’essai Container complet ni de
  validation HACS sur la référence publique. La revue indépendante de cette
  version a porté sur Recorder, sans rejouer les tests.
- Isolated qualification: Core 2026.11.1 and 2026.11.3 backend, pure tests
  on Python 3.13.5 and 3.14.10, Chromium EN/FR on the official HA image
  runtime and official Hassfest. No full Container test or HACS validation
  of the public ref. The independent review for that version focused on
  Recorder and did not rerun tests.

## 0.1.0-alpha.3

### Français

- Les événements Home Assistant sérialisés par WebSocket peuvent de nouveau
  être reconnus. Les nouveaux rapports pertinents rétablissent la disponibilité
  sans assouplir la fraîcheur ni requalifier les observations historiques.
  Les diagnostics distinguent les refus par type, taille et complexité.
  Les refus observés n’ont pas tous la même cause établie et ne constituent
  pas un décompte des données perdues.
- « Reconfigurer » affiche les noms d’entité actuels et conserve les références
  stables. Tout ajout ou remplacement demande une confirmation distincte.
  Une sélection ambiguë impose de rouvrir le formulaire ; un ancien envoi
  ne vaut pas sélection d’un homonyme ni retrait d’une source rétablie.
- Mise à jour depuis alpha.2 testée sur données synthétiques : HA 2026.11.1 /
  Python 3.14.10, deux processus confinés, sans Recorder ni équipement.
  Pas de nouvel essai Container 2026.11.3, navigateur ou pilote réel.
  Préversion passive, sans apprentissage ni commande. Voir les consignes de
  sauvegarde et de retour arrière dans le [README](README.md).

### English

- Home Assistant events serialized by WebSocket can now be recognized.
  Relevant new reports restore availability without relaxing freshness or
  reclassifying historical observations. Diagnostics distinguish type, size,
  and complexity rejections. The observed rejections cannot all be
  assigned a common cause and do not measure data loss.
- Reconfigure shows current entity IDs while retaining stable references.
  Adding or replacing a source requires a separate confirmation. Ambiguous
  selections require reopening the form; replaying an old submission neither
  selects a different entity under the same name nor removes a restored source.
- An alpha.2 upgrade was tested with synthetic data in two isolated HA
  2026.11.1 / Python 3.14.10 processes, without Recorder or equipment.
  No new Container 2026.11.3, browser or live pilot test. Passive prerelease,
  no learning or control. See backup and rollback guidance in the
  [README](README.md).

## 0.1.0-alpha.2

### Français

- Icônes de l’intégration fournies aux formats 256 et 512 px.
- Import Recorder en lecture seule : meilleur signalement des interruptions,
  acquittement transactionnel et pause en cas de compteur contesté.
- Délais de fraîcheur indépendants ; conservation du délai global alpha.1
  pour les sources déjà configurées. La fraîcheur est celle du rapport HA.
- Observation passive des chauffages complémentaires déclarés, transitions
  et agrégats horaires de température locale et puissance électrique.
- Menus administrateur et diagnostics FR/EN : résumé d’import et de stockage,
  maintenance séparée, nom modifiable sans recréer l’entrée.
- Découverte des modes de ventilation et de balayage déclarés ; capteurs
  conditionnels et historique catégoriel, sans retour physique ni commande.
- Export JSON/CSV paginé : révision 5 sans réglages d’air, révision 6 lorsqu’ils
  sont sélectionnés. Voir la [mise à jour et le retour arrière](README.md#mise-à-jour-depuis-alpha1-et-retour-arrière)
  et les validations restantes. Aucun pilotage ni apprentissage.

### English

- Bundled integration icons at 256 and 512 px.
- Read-only Recorder import: clearer interruption diagnostics, transactional
  checkpoint acknowledgement, and a pause for conflicting meter ownership.
- Independent freshness limits carry forward the alpha.1 global limit for
  configured sources. Freshness describes HA reports, not physical readings.
- Passive supplementary heater observations and transitions; hourly local
  temperature and electrical power aggregates.
- Bilingual admin menus and diagnostics: import/storage summaries, separate
  maintenance, and optional renaming without recreating the entry.
- Discover declared fan and swing modes, with conditional sensors and
  categorical history. No physical feedback or equipment commands.
- Paged JSON/CSV export: revision 5 without airflow settings, revision 6 when
  selected. See [update and rollback](README.md#update-from-alpha1-and-roll-back)
  and remaining validation. No equipment control or learning.

## 0.1.0-alpha.1

### Français

- Première distribution expérimentale proposée : observation passive de la
  PAC et de ses sources HA, configuration FR/EN et diagnostics.
- Historique local facultatif, import partiel de Recorder en lecture seule,
  rétention bornée et export CSV/JSON paginé.
- Aucun contrôle, régulation ou apprentissage. Validation V0.1-C partielle ;
  voir les limites et précautions dans le [README](README.md).

### English

- Proposed first experimental distribution: passive observation of the heat
  pump and its HA sources, bilingual setup, and diagnostics.
- Optional local history, partial read-only Recorder import, bounded
  retention, and paginated CSV/JSON export.
- No equipment control, regulation, or learning. V0.1-C is only partially
  validated; see the [README](README.md) for limitations and precautions.
