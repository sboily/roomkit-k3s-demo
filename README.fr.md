# Un agent multimodal sur Kubernetes avec roomkit

[English](README.md) · Français

Un onglet, une conversation. Tu écris, tu parles, tu montres une photo, tu demandes un dessin : tout arrive dans la même room roomkit. GPT-Live écoute et parle depuis la passerelle qui tient le WebRTC. Chaque tour de l’agent, écrit ou dicté, tourne sur un pool de workers Rust. Demande-lui de changer de pod, au clavier ou à la voix : la conversation continue sur un autre worker, en direct. Chaque couche se met à l’échelle seule, et perdre un worker ne perd pas la conversation.

[Votre agentique cloud native · diapositives HTML](presentation/fr.html), aussi [en anglais](presentation/index.html). Depuis un clone, ouvre ce fichier dans ton navigateur. Les flèches changent de diapositive, **S** affiche le sommaire, **N** les notes, **P** ouvre la vue présentateur (notes, diapositive suivante et chronomètre, synchronisés avec la fenêtre projetée) et **F** le plein écran. La présentation fonctionne hors ligne. Le lien vers la démo utilise le cluster local.

## Démarrage sur un portable

Il faut Docker avec Buildx, kubectl, OpenSSL et curl. Si k3d est absent, le lanceur télécharge sa version 5.9.0 dans `.tools/` et vérifie son SHA-256. Le générateur de charge utilise `uv`. Depuis un clone du dépôt, lance la commande suivante.

```sh
./demo up
```

Ouvre **http://127.0.0.1:8080**. Dans un second terminal, `./demo logs` suit en direct les logs des passerelles et des workers : chaque message, chaque délégation de la voix, chaque outil appelé, le modèle, sa latence et le pod qui a servi le tour. Les pods qui démarrent pendant la démo s’ajoutent au flux. Le script crée un cluster k3s nommé `roomkit-demo`, construit l’image pour l’architecture de la machine et l’importe dans le cluster. Le premier lancement télécharge les images et compile les dépendances Rust. Les suivantes réutilisent le cache Docker. Le kubeconfig du cluster de démo se trouve dans `.kubeconfig`, ignoré par Git. Les ports 8080 et 3478 doivent être disponibles en local.

Le mode initial **fixture** permet de répéter sans clé et sans facture. Le navigateur, WebRTC, TURN, les pods, Redis, le moteur roomkit et les appels d’outil tournent réellement. Un service local imite les trois API OpenAI utilisées. La Responses API sert l’agent des workers : selon la demande, elle appelle `locate_agent`, `switch_pod`, le skill de la plateforme ou `generate_image`. L’API Images renvoie toujours le même phare. Le WebSocket GPT-Live attend un quart de seconde de son suivi d’une pause, « entend » une question, la délègue à l’application, puis dit la réponse du worker par une tonalité à 880 Hz.

## Conversation avec OpenAI

Donne la clé par un fichier ou par la variable `OPENAI_API_KEY`.

```sh
MODE=openai OPENAI_KEY_FILE=~/.secrets/openai ./demo up
```

Le lanceur place la clé dans le **Secret Kubernetes `openai`** du namespace `roomkit-demo`. La passerelle et les workers la lisent côté serveur. La ConfigMap `settings` contient les paramètres publics. Il faut que la clé ait accès à ces modèles.

| Rôle | Modèle par défaut | Variable |
| --- | --- | --- |
| Voix : écoute et parole | `gpt-live-1.1`, voix `brise` | `LIVE_MODEL`, `LIVE_VOICE` |
| Agent : chat et raisonnement de la voix | `gpt-6.1-terra`, effort de raisonnement `low` | `REASONING_MODEL`, `REASONING_EFFORT` |
| Dessin | `gpt-image-2.6-flare`, qualité `medium` | `IMAGE_MODEL`, `IMAGE_QUALITY` |

GPT-Live écoute et parle en même temps. Quand il faut réfléchir ou agir, il délègue en mode intégrateur : la passerelle transforme la délégation en instruction roomkit adressée à l’agent de la room, qui tourne sur un worker avec Terra et ses outils, puis GPT-Live dit la réponse. Le chat et la voix partagent donc un seul agent, sur le même worker. Il appelle Terra par la Responses API, la seule par laquelle GPT-6.1 Terra accepte des outils. [Modèles OpenAI](https://developers.openai.com/api/docs/models) · [GPT-Live](https://developers.openai.com/api/docs/guides/live) · [Délégation GPT-Live](https://developers.openai.com/api/docs/guides/live-delegation) · [Génération d’images](https://developers.openai.com/api/docs/guides/image-generation)

Dans le navigateur :

- **Écris** : l’agent répond, et la page note le worker qui a servi le tour. En haut à droite, une pastille par worker du pool ; celle en couleur tient la room.
- **Demande où il tourne** : `locate_agent` donne le pod, son nœud, son IP, son ancienneté, le modèle et la taille du pool.
- **Demande-lui de changer de pod** : `switch_pod` désigne un autre worker, la pastille colorée se déplace, et le tour suivant tourne là-bas avec tout l’historique.
- **Demande comment marche la plateforme** : l’agent active le skill `roomkit-platform`, rangé dans `skills/`, et répond à partir de lui.
- **Montre une image** : bouton **Image**, glisser-déposer ou coller. Le navigateur la réduit à 1280 px, puis l’agent la voit.
- **Demande un dessin**, à l’écrit ou à l’oral : l’image arrive dans le chat.
- **Parle** : le bouton ouvre un appel WebRTC. Parle librement, GPT-Live peut couper la parole et être coupé. Tes mots et les siens s’écrivent dans le chat pendant qu’on parle. La voix pense sur le même worker que le chat : demande-lui à voix haute de changer de pod, ou ce qu’elle vient de dessiner.

Les quatre suggestions au-dessus du champ de saisie lancent ces demandes en un clic. Le fil défile dans la page, le champ de saisie reste visible. L’interface est en anglais ; l’agent et la voix répondent dans la langue de l’utilisateur.

En mode OpenAI, la voix entendue est synthétique et les images sont générées par IA.

## Ce qui change quand on ajoute des pods

```mermaid
flowchart LR
    B[Navigateur] -->|WebSocket · texte, images, signalisation| G[Passerelles roomkit · rooms, GPT-Live]
    B -->|WebRTC · relais TURN sur TCP| T[coturn]
    T <-->|Opus · réseau des pods| G
    G <-->|session GPT-Live · délégations| L[OpenAI GPT-Live]
    G <-->|tours et placement · images| R[(Redis)]
    R <--> W[Workers Rust · agent, outils, skill]
    W <-->|Responses · Images| O[OpenAI]
```

Une connexion WebSocket crée une room dans la mémoire de sa passerelle. L’offre et la réponse SDP passent sur cette même connexion. WebRTC transporte le son sur une piste Opus bidirectionnelle, que la passerelle relaie vers la session GPT-Live. Le relais TURN rejoint les adresses privées des pods. En k3d, deux ports TCP publiés sur le loopback donnent accès aux Services Kubernetes.

Une délégation de GPT-Live devient une instruction roomkit (`EventType::Instruction`) adressée à l’agent : la room ne la stocke pas, elle stocke seulement la réponse, qui y renvoie (`responds_to`). La passerelle relit cette réponse et la rend à GPT-Live, qui la dit.

Les images ne voyagent jamais dans les tours. Leurs octets restent une heure dans Redis, la room ne porte qu’une référence `media://<id>`, et le worker relit l’image au moment du tour (`ImageResolver` de roomkit-ai). Quand l’agent dessine, le worker ne possède pas la room : il publie l’image par la passerelle qui la possède (`current_turn_host().send_event`). N’importe quelle passerelle sert ensuite `/media/<id>`.

roomkit conserve le placement d’un agent dans sa room tant que son exécuteur est disponible. Après avoir ajouté des **workers**, ouvre de nouvelles rooms pour voir leur répartition, ou demande à l’agent de changer de pod : `switch_pod` inscrit un autre worker comme détenteur de la room dans le registre de roomkit (`TurnRegistry::hold`), et le placement suivant le lit, comme après une panne. Seul dans le pool, l’agent le dit et propose la commande de mise à l’échelle : c’est un bon moment pour la lancer en direct. Ajouter des **passerelles** augmente le nombre de connexions et d’appels vocaux simultanés : le déploiement en lance deux. Une conversation active reste sur sa passerelle. Fermer l’onglet libère la room. Redémarrer une passerelle coupe ses appels et perd leur historique en mémoire.

## Perdre un worker

Avec au moins deux workers, garde un onglet ouvert et `./demo logs` en marche, lance le chaos, puis pose des questions :

```sh
./demo chaos --violent          # fait tomber chaque worker dès qu’il commence un tour, jusqu’à Ctrl-C
./demo chaos --violent --every 10   # la même chose, plus un worker toutes les 10 s
./demo chaos                    # fait tomber les workers l’un après l’autre, toutes les 10 s
./demo chaos --every 5
./demo chaos <suffixe du pod>   # fait tomber ce pod une fois, par exemple ./demo chaos k586d
```

`chaos` tue le processus par SIGKILL, comme une panique ou l’OOM killer : pas d’arrêt gracieux. En mode violent, le worker qui prend ta question tombe une demi-seconde après le début du tour. Le tour rejoué est épargné : chaque question tombe une fois puis reçoit sa réponse, et la question suivante fait tomber le worker suivant. Les boucles ne touchent jamais au dernier worker prêt, et remplacent chaque pod qu’elles font tomber par un nouveau : un conteneur tué encore et encore, Kubernetes attend de plus en plus longtemps avant de le relancer (CrashLoopBackOff). Un crash isolé laisse Kubernetes redémarrer le conteneur sous le même nom de pod. Sur k3d, le processus est tué sur le nœud ; sur un autre cluster, `chaos` force la suppression du pod. Après 3 s sans heartbeat, roomkit déclare le worker perdu : la démo règle `LOST_AFTER_S=3`, là où le `heartbeat_timeout` par défaut de roomkit est de 10 s. La passerelle rejoue alors le tour sur un worker vivant : le message de l’utilisateur est déjà dans la room, elle demande donc à l’agent d’y répondre à nouveau, et la page signale la reprise. Un tour envoyé à un worker mort au repos est traité de la même façon. La passerelle possède la room et joint les 50 derniers événements à chaque requête de tour : l’agent garde le fil.

À l’arrêt gracieux (`./demo kube delete pod`, mise à l’échelle vers le bas, rolling update), le worker termine ses tours en cours avant de quitter le registre : rien à rejouer. Une passerelle, elle, garde ses rooms et ses appels en mémoire : la faire tomber termine ses conversations.

## Démonstration de charge

Dans un deuxième terminal, depuis le dépôt, suis les pods et ce qu’ils font.

```sh
./demo logs
```

Dans un troisième, compare une puis trois répliques sur la même charge.

```sh
uv run scripts/load.py --rooms 40 --concurrency 8 --turns 2 --voice-percent 25
./demo kube scale deployment/worker --replicas=3
./demo kube rollout status deployment/worker
uv run scripts/load.py --rooms 40 --concurrency 8 --turns 2 --voice-percent 25 --min-workers 3
```

Le script ouvre jusqu’à huit conversations simultanées. Sur quarante rooms, trente écrivent à l’agent par le WebSocket de chat, dix lui parlent en temps réel avec aiortc. Le JSON donne le nombre de tours attendus et terminés, les erreurs, les p50/p95/p99, les tours texte et vocaux par worker (`text_turns_per_worker`, `voice_turns_per_worker`), les tours vocaux par passerelle (`voice_turns_per_gateway`) et les rooms par passerelle. Le processus retourne un code non nul si une session échoue, si un tour manque ou si moins de workers que `--min-workers` ont servi des tours.

- **Chat** : durée depuis l’envoi du texte jusqu’à la réponse de l’agent texte dans la bonne room. En répétition, le script vérifie que le pod cité par l’outil est bien le worker qui a servi le tour.
- **Voix** : durée depuis la fin de la question jusqu’à la réception d’audio audible par le client. Elle comprend la délégation, le tour sur un worker et le retour vers GPT-Live. La fixture attend 400 ms de silence avant de considérer la question finie, comme un détecteur de fin de parole ; cette attente fait partie de la mesure. En répétition, le script vérifie aussi la fréquence de la tonalité de retour. La négociation ICE est exclue.
- **Débit** : tours terminés divisés par la durée totale de l’essai, installation des connexions comprise. Le générateur fonctionne en boucle fermée. Pour chercher la saturation, augmente la concurrence par paliers et observe aussi les ressources du générateur.

Pour une charge intensive reproductible, utilise le mode fixture. En mode OpenAI, le script exige `--live` et les appels sont facturés. Pour tester la voix réelle, fournis un WAV PCM16 mono à 48 kHz avec une question parlée de moins de 19 secondes.

```sh
uv run scripts/load.py --live --rooms 1 --concurrency 1 --turns 1 --voice-percent 100 --wav question.wav
```

Pour montrer l’autoscaling CPU, active le HPA après la comparaison manuelle. Il vise 65 % des demandes CPU du worker, entre une et huit répliques, et dépend de Metrics Server. L’attente d’une API distante peut laisser le CPU bas. Sur scène, le compteur `text_turns_per_worker` montre directement si les nouvelles répliques ont servi du travail.

```sh
./demo kube apply -f k8s/hpa.yaml
./demo kube get hpa -w
```

Depuis un autre terminal, maintiens une charge texte pendant plusieurs collectes de Metrics Server. Adapte le nombre de rooms à la vitesse de la machine.

```sh
uv run scripts/load.py --rooms 5000 --concurrency 32 --turns 6 --voice-percent 0
```

Mesures du 11 décembre 2026 sur le portable de validation (k3s ARM64, VM Docker de 4 vCPU), en mode fixture, avec deux passerelles :

| Essai | Résultat |
| --- | --- |
| 40 rooms mixtes, 1 worker | 80 tours sur 80 en 15,9 s : 60 tours texte et 20 tours vocaux, tous sur le worker. p95 chat 46 ms, p95 voix 550 ms. |
| 40 rooms mixtes, 3 workers | 80 tours sur 80 en 15,9 s. Tours répartis en **24, 28 et 28**, texte et voix confondus. p95 chat 45 ms, p95 voix 550 ms. |
| 5 000 rooms texte, HPA | 30 000 tours sur 30 000 en 48 s, soit 621 tours par seconde, p95 55 ms. Le HPA est passé de 1 à 4 puis 8 workers en 30 s. |
| Suppression gracieuse d’un worker | Les 6 tours suivants de la room servis par un autre worker, sans erreur. |
| SIGKILL d’un worker en plein tour, mode OpenAI | `./demo chaos --violent`, worker perdu au bout de 3 s : le tour rejoué sur un worker vivant, la réponse arrivée 7,8 s après la question, sans erreur. |

Le profil mixte montre le placement des conversations, pas un gain de capacité : avec un modèle simulé, un worker suffit. Le test soutenu exerce l’autoscaler.

## Autre cluster k3s ou Kubernetes

Utilise une image disponible pour tous les nœuds. Après publication du dépôt sur GitHub, le workflow manuel **Build demo image** peut la construire pour Linux AMD64 et ARM64 et la publier sur GHCR sous le tag `sha-<commit complet>`. Le paquet doit être accessible au cluster. Avec une image déjà publiée, `IMAGE=… ./demo up` saute aussi la compilation locale. [Création d’un cluster k3d](https://k3d.io/stable/usage/commands/k3d_cluster_create/) · [Import d’images k3d](https://k3d.io/stable/usage/commands/k3d_image_import/)

```sh
export KUBECONFIG=/chemin/vers/le/kubeconfig
export IMAGE=ghcr.io/mon-organisation/roomkit-k3s-demo:sha-mon-commit
MODE=openai ./demo deploy
./demo forward
```

`deploy` utilise le contexte Kubernetes courant. Les Services y restent internes. `forward` ouvre l’interface et le relais sur ton poste pour un essai individuel. Pour les essais de charge distants, utilise une liaison stable vers les deux Services. Sur un cluster privé, `./demo nodeports` expose la passerelle sur 30080/TCP et TURN sur 30478/TCP. Un tunnel SSH vers un nœud joignable donne au navigateur la même origine locale :

```sh
ssh -N -L 8080:127.0.0.1:30080 -L 3478:127.0.0.1:30478 utilisateur@noeud
```

Adapte l’adresse de destination à l’IP privée du nœud si ses NodePorts y sont liés. Pour un domaine, termine HTTPS/WSS devant la passerelle et règle `TURN_URL` sur le relais accessible aux clients au déploiement. Cette démo vise un environnement privé. Une ouverture publique avec une clé facturable demande un contrôle d’accès aux sessions et au relais. Le quota OpenAI et le débit de TURN restent partagés entre les pods.

## Fermer la démo

```sh
./demo down
```

Sur un cluster existant, `./demo kube delete namespace roomkit-demo` retire les ressources de la démo si ce namespace lui est réservé.

## Licence

[MIT](LICENSE). Les polices de `web/fonts/` (Space Grotesk, Inter, JetBrains Mono) sont sous SIL Open Font License 1.1 : leurs licences sont à côté d’elles. `LICENSE-OPUS` couvre le codec Opus compilé dans l’image.
