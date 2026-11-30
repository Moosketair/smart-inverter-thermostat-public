# Smart Inverter Thermostat

![Icône Smart Inverter Thermostat / Smart Inverter Thermostat icon](custom_components/smart_inverter_thermostat/brand/icon.png)

[Français](#français) · [English](#english) · [Changelog](CHANGELOG.md) · [MIT](LICENSE)

## Français

**`0.1.0-alpha.3` — version expérimentale, exclusivement passive.** Malgré son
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
  de Recorder en lecture seule et exports locaux CSV/JSON paginés. Les exports
  pseudonymisés ne sont pas anonymes ; ne pas partager de lien signé ni de
  diagnostic brut. Recorder peut enregistrer les capteurs SIT selon les
  réglages HA, même lorsque l’historique SIT est désactivé.
- Options administrateur : nom de l’instance, fraîcheur, chauffages,
  conservation, résumé d’import et maintenance distincte. Agrégats de cinq
  minutes pour la PAC et d’une heure pour la température et la puissance des
  chauffages. Les réglages d’air sont catégoriels, sans agrégat. Ni eux ni les
  chauffages ne sont reconstitués depuis Recorder. Ne pas additionner brut,
  agrégats et transitions. Aucune utilisation de l’humidité.

### Validations et limites

Version de référence : **HA 2026.11.1 / Python 3.14.10**, sur banc isolé
avec des données synthétiques. La compatibilité HA 2026.11.3 et Container,
les écrans navigateur FR/EN, l’installation via le Marketplace de bout en
bout, les contrôles officiels HACS/Hassfest et les équipements réels restent
non validés. Les icônes sont fournies dans l’intégration. Aucun gain d’énergie
ni durée minimale de rétention ne sont garantis ; les objectifs de 48 h
brutes et 90 jours optimisés restent soumis à la capacité. Aucun import
partiel ni état d’avancement Recorder ne prouve une couverture continue.

### Installation depuis une source personnalisée

Uniquement **après publication** et d’abord sur une instance de test isolée.
Utiliser HA **2026.11.1 ou ultérieur** ; seule `2026.11.1` est la version de
référence testée. Installer sous un compte administrateur HA. Si le domaine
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
5. Dans **Paramètres → Appareils et services → Entrées d’aide**, créer
   **Smart Inverter Thermostat**. C’est une entrée d’aide (`helper`), pas une
   entrée de la liste principale Intégrations. Pour gérer une entrée existante,
   partir de son service dans **Appareils**, ou ouvrir
   `/config/integrations/integration/smart_inverter_thermostat` dans votre HA.
   Pour un premier essai, laisser l’historique désactivé.

Le dépôt est destiné à l’ajout par lien ; aucune candidature au catalogue
officiel avant la V1.0. Une première installation sur une instance réelle,
si elle est autorisée séparément, est un pilote progressif effectué manuellement
par le responsable, après sauvegarde. Ce guide ne l’autorise pas.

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

**`0.1.0-alpha.3` — experimental and strictly passive.** Despite the name, this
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
  paginated local CSV/JSON exports. Pseudonymized exports are not anonymous.
  Do not share signed links or raw diagnostics. HA Recorder may store SIT
  sensor states according to its configuration even with SIT history off.
- Admin options for naming, freshness, heaters, retention, import summary and
  separate maintenance. Five-minute heat pump aggregates and hourly
  supplementary heater temperature/power aggregates. Fan and swing settings
  are categorical, with no aggregates. Neither they nor supplementary
  heaters are backfilled from Recorder. Do not add raw, aggregate and
  transition records together. Humidity is not used.

### Validation and limitations

Reference: **HA 2026.11.1 / Python 3.14.10**, on an isolated synthetic
test bench. HA 2026.11.3, the Container image, FR/EN browser screens,
end-to-end Marketplace installation, official HACS/Hassfest checks, and real
equipment remain unvalidated. The integration ships its icons. No energy
savings or minimum retention are guaranteed: 48 raw hours and 90 optimized
days are targets subject to capacity. Partial Recorder imports and their
progress do not prove continuous coverage.

### Install from a custom repository

Only **after publication**, and start on an isolated test instance. Use HA
**2026.11.1 or later**; `2026.11.1` is the only tested HA reference version.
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
5. Go to **Settings → Devices & services → Helpers** and create
   **Smart Inverter Thermostat**. It is a `helper`, not listed on the main
   Integrations dashboard. Manage existing entries from the SIT service under
   **Devices** or open `/config/integrations/integration/smart_inverter_thermostat`
   in your HA. Leave history off on a first trial.

The repository is meant to be added from a link. No submission to the official
catalog before V1.0. Any first installation on a real instance is a gradual
pilot, performed manually by the maintainer after a backup and separate
approval. This guide does not authorize it.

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
