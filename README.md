# Smart Inverter Thermostat

![Icône Smart Inverter Thermostat / Smart Inverter Thermostat icon](custom_components/smart_inverter_thermostat/brand/icon.png)

[Français](#français) · [English](#english) · [Changelog](CHANGELOG.md) · [MIT](LICENSE)

## Français

**`0.1.0-alpha.7` — version expérimentale, exclusivement passive.** Malgré son
nom, cette version observe votre PAC air/air inverter ; elle ne la pilote pas.
Elle ne régule pas, n'apprend pas et n'envoie aucune commande aux équipements,
même en cas de panne ou lors du retrait. Elle lit les états Home Assistant (HA)
et publie ses propres capteurs et diagnostics. Aucune télémétrie de
l'intégration. Ne pas installer sur une instance de production.

### Ce que l’alpha fournit

- Configuration et reconfiguration FR/EN : une entité `climate` de la PAC et
  une sonde ambiante indépendante. Puissance électrique, température extérieure
  et référence de température souhaitée sont facultatives.
- Mode, activité déclarée, consigne observée, températures et diagnostics.
  La fraîcheur du rapport HA se règle par source ; elle ne prouve ni l’âge
  de la mesure physique ni une panne pendant le silence.
- Chauffages complémentaires de la zone, sur déclaration : état, mode,
  activité, température locale ou puissance électrique selon les sources
  choisies. Pas de détection automatique ni d’estimation d’apport. Une
  température de chauffage n’est pas la température ambiante ; la puissance
  électrique n’est ni la chaleur produite ni une preuve d’activité compresseur.
- Ventilation, balayage générique et balayage horizontal : modes et listes
  déclarés par la PAC dans HA, selon les capacités exposées. Pas de vitesse,
  débit ou position physique confirmés. Un balayage générique ne désigne pas
  nécessairement l’axe vertical.
- Historique SQLite local désactivé par défaut : observations brutes et
  agrégats, rétention configurable et bornée par la capacité, import partiel
  de Recorder en lecture seule et exports locaux ZIP, CSV et JSON. Les exports
  pseudonymisés ne sont pas anonymes ; ne pas partager de lien signé ni de
  diagnostic brut. Recorder peut enregistrer les capteurs SIT selon les
  réglages HA, même lorsque l’historique SIT est désactivé.
- Options administrateur : nom de l’instance, fraîcheur, chauffages,
  conservation, résumé d’import et maintenance distincte. Agrégats de cinq
  minutes pour la PAC et d’une heure pour la température et la puissance des
  chauffages. Les réglages d’air sont catégoriels, sans agrégat. Ni eux ni les
  chauffages ne sont reconstitués depuis Recorder. Ne pas additionner brut,
  agrégats et transitions. Aucune utilisation de l’humidité.

### Fraîcheur, disponibilité et contexte

Une température ambiante ou extérieure disponible peut rester visible comme
dernière valeur connue, sans preuve fraîche ni couverture historique. Les
autres signaux gardent leurs propres règles ; les seuils restent réglables par
source. Une écriture HA ne date pas la mesure physique. Une source
indisponible reste indisponible. Aucun changement de Zigbee2MQTT n’est requis.

### Validations et limites

Qualification sur données synthétiques : Core 2026.11.1 et 2026.11.3
(fixtures 2026.11.1), tests purs sous Python 3.13.5 et 3.14.10 et recette
Chromium FR/EN sur le runtime officiel extrait. Pas de recette sur équipement réel.

### Installation depuis une source personnalisée

Uniquement **après publication** et d’abord sur une instance de test isolée.
Utiliser HA **2026.11.1 ou ultérieur** ; voir les versions testées ci-dessus. Installer sous un compte administrateur HA. Si le domaine
est déjà installé depuis une autre source, ne pas superposer les deux copies.
Ne pas modifier les thermostats ou automatisations existants.

1. Sauvegarder HA, y compris sa configuration, ses données et sa version
   précédente de l’intégration le cas échéant. Vérifier que la restauration
   est possible.
2. Ouvrir **Paramètres → Marketplace → Ajouter depuis un lien**. Lire et
   accepter l’avertissement du Marketplace, puis connecter GitHub si demandé.
3. Entrer `Moosketair/smart-inverter-thermostat-public`, puis **Ajouter**.
   Si le type est demandé, sélectionner **Intégration**.
4. Ouvrir la fiche et vérifier la version ou le commit affiché avant
   d’installer. Sans release GitHub, le Marketplace installe depuis la branche
   par défaut et peut afficher un hash ; vérifier soi-même le minimum HA.
   Suivre la réparation de redémarrage si elle apparaît.
5. Dans **Paramètres → Appareils et services → Intégrations**, choisir
   **Ajouter une intégration**, puis **Smart Inverter Thermostat**. Les
   entrées existantes passent des aides aux intégrations sans être recréées.
   Pour un premier essai, laisser l’historique désactivé.

Le dépôt est destiné à l’ajout par lien ; aucune candidature au catalogue
officiel avant la V1.0. Une première installation sur une instance réelle,
si elle est autorisée séparément, est un pilote progressif effectué manuellement
par le responsable, après sauvegarde. Ce guide ne l’autorise pas.

### Mise à jour depuis alpha.5 ou alpha.4

Faire une sauvegarde froide du code, de la configuration, des registres et
du stockage SQLite SIT. Mettre à jour sans recréer l’entrée ; vérifier les
identifiants, l’historique et la tuile Intégrations. Pour revenir en arrière,
restaurer ensemble les fichiers du même point de sauvegarde.

### Mise à jour depuis alpha.3 et retour arrière

Arrêter HA sur le banc de test. Vérifier une sauvegarde froide du code alpha.3, de la configuration et des registres HA ainsi que de tout le stockage SQLite SIT, journaux présents compris. Remplacer le code du même domaine sans recréer l’entrée. Après redémarrage, vérifier les sources, l’historique et l’export avant tout autre changement. Pour revenir à alpha.3, arrêter HA et restaurer l’ensemble du même point de sauvegarde sans fusion ni purge Recorder. Le binaire alpha.3 ne reconnaît pas toute la nouvelle preuve de liaison alpha.4.

Dans **Configurer → Exporter les données**, garder le ZIP complet par défaut
et choisir JSON ou CSV. La période peut couvrir **tout l’historique
disponible**. Un seul téléchargement, avec découpage interne automatique
et manifeste SHA‑256. Le fichier unique (8 000 lignes, 8 Mio, 15 s) et les
pages séparées restent disponibles. Le ZIP nécessite un volume Linux qui
gère `O_TMPFILE`, avec assez d’espace et d’inodes libres. Un instantané
cohérent en mémoire isole le ZIP des nouvelles écritures et de la rétention.
Prévoir de la RAM pour la copie (jusqu’à 128 Mio de pages SQLite, plus les
surcoûts et tampons). Les limites d’export restent applicables. « Complet »
ne signifie pas couverture continue ; ne pas partager le lien signé.

### Mise à jour depuis alpha.2

Arrêter HA et sauvegarder ensemble le code, la configuration et les registres
HA, ainsi que le répertoire de stockage SIT, selon les précautions ci-dessous.
Mettre à jour le même domaine vers `0.1.0-alpha.3`, sans recréer l’entrée.
Après redémarrage, attendre de nouveaux rapports pertinents, puis vérifier les
sources et l’historique. Aucun schéma historique ne change. Pour revenir à
alpha.2, restaurer ensemble ces mêmes fichiers depuis la sauvegarde à froid
alpha.2, sans fusion avec l’état alpha.3. Ne pas purger Recorder.

### Mise à jour depuis alpha.1 et retour arrière

1. Sur une instance de test, arrêter HA proprement avant la copie hors ligne.
   Constituer une sauvegarde cohérente d’alpha.1 : conserver le dossier de code
   `custom_components/smart_inverter_thermostat/` et la configuration HA,
   **y compris** les fichiers cachés de `.storage` (entrées et registres) et
   tout `.storage/smart_inverter_thermostat/` (bases SIT et éventuels fichiers
   SQLite associés). Vérifier le contenu et la restaurabilité de la sauvegarde ;
   conserver sa clé de déchiffrement s’il y en a une. Un export JSON/CSV ne
   remplace pas cette sauvegarde. Ne pas copier une base active.
2. Mettre à jour **le même domaine** vers `0.1.0-alpha.2`, sans désinstaller ni
   recréer l’entrée, puis redémarrer HA. Le délai global enregistré est recopié
   dans les délais indépendants des sources configurées. Vérifier l’entrée,
   ses sources, l’historique activé, le résumé Recorder et un export avant
   d’ajouter un chauffage ou de modifier les réglages.
3. En cas de retour arrière, arrêter HA. Conserver séparément, si nécessaire,
   la copie ou les exports alpha.2 ; les nouvelles écritures et réglages
   ne feront pas partie de l’état restauré. Restaurer **ensemble depuis le même
   point alpha.1** le code, la configuration et les registres HA, ainsi que
   le répertoire SQLite de SIT. Remplacer les jeux de fichiers, ne pas fusionner
   avec l’état alpha.2 ni laisser de fichier SQLite associé plus récent.
   Redémarrer puis vérifier l’entrée, les sources et l’historique restaurés.
   Une restauration HA complète remet aussi ses autres réglages au point
   choisi. Ne pas purger Recorder ni tenter d’ouvrir l’état alpha.2 sous
   alpha.1 : la rétrogradation sur place n’est pas garantie.

## English

**`0.1.0-alpha.7` — experimental and strictly passive.** Despite the name, this
version observes your inverter air-to-air heat pump; it does not control it.
It does not regulate, learn, or send equipment commands, even on failure or
removal. It reads Home Assistant (HA) states and exposes its own sensors and
diagnostics. The integration sends no telemetry. Do not install it on a
production instance.

### What this alpha provides

- English and French setup and reconfiguration: a native heat pump `climate`
  entity and an independent room temperature sensor. Electrical power,
  outdoor temperature, and a desired-temperature reference are optional.
- Reported mode, activity, observed setpoint, temperatures, and diagnostics.
  Report age is configurable per source. HA report age does not prove the
  age of a physical measurement or establish failure when reports stop.
- Optional supplementary heaters in the current zone: configured state, mode,
  activity, local temperature or electrical power. No automatic detection or
  heat output estimate. A heater probe is not a room reference, and electrical
  power does not establish heat output or compressor activity.
- Native fan, generic swing and horizontal swing modes and mode lists when
  declared in HA. No confirmed speed, airflow or physical louver position.
  Generic swing does not necessarily mean vertical swing.
- Opt-in local SQLite history: raw observations and aggregates, configurable
  retention subject to capacity, partial read-only Recorder import, and
  local ZIP, CSV and JSON exports. Pseudonymized exports are not anonymous.
  Do not share signed links or raw diagnostics. HA Recorder may store SIT
  sensor states according to its configuration even with SIT history off.
- Admin options for naming, freshness, heaters, retention, import summary and
  separate maintenance. Five-minute heat pump aggregates and hourly
  supplementary heater temperature/power aggregates. Fan and swing settings
  are categorical, with no aggregates. Neither they nor supplementary
  heaters are backfilled from Recorder. Do not add raw, aggregate and
  transition records together. Humidity is not used.

### Freshness, availability and context

Available room and outdoor temperatures may remain visible as last known
values without fresh evidence or historical coverage. Other signals keep
their own policies, and thresholds remain configurable per source. An HA
write is not a physical measurement timestamp. Unavailable sources stay
unavailable. No Zigbee2MQTT changes are required.

### Validation and limitations

Synthetic qualification: Core 2026.11.1 and 2026.11.3 (2026.11.1
fixtures), pure tests under Python 3.13.5 and 3.14.10, and EN/FR Chromium on
the extracted official runtime. No real equipment acceptance test.

### Install from a custom repository

Only **after publication**, and start on an isolated test instance. Use HA
**2026.11.1 or later**; see the tested versions above.
Use an HA administrator account. If the same domain is already installed from
another source, do not install over that copy. Leave existing thermostats and
automations unchanged.

1. Back up HA, including configuration, data, and the previous integration
   version if applicable. Verify that the backup can be restored.
2. Open **Settings → Marketplace → Add from link**. Read and accept the
   Marketplace warning and connect GitHub if prompted.
3. Enter `Moosketair/smart-inverter-thermostat-public`, then select **Add**.
   If asked for a type, select **Integration**.
4. Open the repository page and verify the version or commit before
   installing. Without a GitHub release, the Marketplace installs from the
   default branch and may show a commit hash; check the HA minimum yourself.
   Follow the restart repair if shown.
5. Under **Settings → Devices & services → Integrations**, select
   **Add integration**, then **Smart Inverter Thermostat**. Existing entries
   move from Helpers to Integrations without being recreated. Leave history
   off on a first trial.

The repository is meant to be added from a link. No submission to the official
catalog before V1.0. Any first installation on a real instance is a gradual
pilot, performed manually by the maintainer after a backup and separate
approval. This guide does not authorize it.

### Upgrade from alpha.5 or alpha.4

Take a cold backup of the code, configuration, registries and SIT SQLite
store. Upgrade without recreating the entry; verify identifiers, history and
the Integrations tile. To roll back, restore the files from the same backup.

### Upgrade from alpha.3 and roll back

Stop HA on the test bench. Verify a consistent cold backup of the alpha.3 code, HA configuration and registries, and the entire SIT SQLite store including any journals. Replace the code for the same domain without recreating the entry. After restart check the sources, history and an export before any other change. To roll back, stop HA and restore the whole backup without merging file sets or purging Recorder. Alpha.3 does not recognize all the new alpha.4 binding evidence.

In **Configure → Export data**, keep the default ZIP mode and choose JSON
or CSV. You can select **all available history**. One download contains
automatically split files and a SHA‑256 manifest. Single-file export
(8,000 rows, 8 MiB, 15 s) and separate pages are still available. ZIP
requires a Linux filesystem that supports `O_TMPFILE`, with sufficient disk
space and free inodes. A consistent in-memory snapshot isolates the ZIP
from new writes and retention. Allow additional RAM for the snapshot
(up to 128 MiB of SQLite pages, plus overhead and buffers). Export resource
limits still apply. Completeness does not mean continuous coverage.
Do not share signed links.

### Update from alpha.2

Stop HA and back up the code, HA configuration and registries, and SIT storage
together, following the precautions below. Update the same domain to
`0.1.0-alpha.3` without recreating the entry. After restarting, wait for
relevant new reports, then check sources and history. The history schema is
unchanged. To return to alpha.2, restore these files together from the cold
alpha.2 backup rather than merging with alpha.3 files. Do not purge Recorder.

### Update from alpha.1 and roll back

1. On a test instance, shut down HA cleanly before making an offline copy.
   Keep a consistent alpha.1 backup: the integration code directory
   `custom_components/smart_inverter_thermostat/` and HA configuration,
   **including** hidden `.storage` files (entries and registries) and all of
   `.storage/smart_inverter_thermostat/` (SIT databases and any SQLite sidecar
   files). Verify the backup contents and that it can be restored; keep its
   decryption key if applicable. JSON/CSV exports are not a substitute. Do not
   copy a live database.
2. Update **the same domain** to `0.1.0-alpha.2`, without uninstalling it or
   recreating the entry, then restart HA. The saved global age limit is copied
   into the independent limits for configured sources. Check the entry,
   sources, enabled history, Recorder summary and an export before adding
   heaters or changing settings.
3. To roll back, stop HA. Archive a separate alpha.2 copy or export if needed;
   new writes and settings will not be in the restored state. Restore the
   code, HA configuration and registries, and SIT's SQLite directory
   **together from the same alpha.1 recovery point**. Replace the file sets;
   do not merge them with alpha.2 or leave newer SQLite sidecar files. Restart
   and check the restored entry, sources and history. A full HA restore also
   reverts unrelated HA settings to that recovery point. Do not purge Recorder
   or attempt to open alpha.2 state with alpha.1: in-place downgrade is not
   guaranteed.
