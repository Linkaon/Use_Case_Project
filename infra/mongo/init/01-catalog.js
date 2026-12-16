// =====================================================================
//  MongoDB — base "market", collection "catalog" (schéma souple).
//  Exécuté une seule fois au premier démarrage du conteneur mongo.
// =====================================================================
const db = db.getSiblingDB("market");

// Utilisateur dédié au service catalogue (mot de passe venant du .env)
db.createUser({
  user: "catalog_svc",
  pwd: process.env.CATALOG_DB_PASSWORD,
  roles: [{ role: "readWrite", db: "market" }],
});

// Validation légère : les champs communs sont contrôlés, "attributes" reste libre.
db.createCollection("catalog", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["product_id", "name", "category", "price_cents", "status"],
      properties: {
        product_id: { bsonType: "int", minimum: 1 },
        name: { bsonType: "string", minLength: 1 },
        category: { bsonType: "string" },
        price_cents: { bsonType: "int", minimum: 0 },
        status: { enum: ["active", "inactive"] },
        tags: { bsonType: "array", items: { bsonType: "string" } },
        description: { bsonType: "string" },
        attributes: { bsonType: "object" },
        indexed_at: { bsonType: "date" },
      },
    },
  },
  validationLevel: "strict",
});

db.catalog.createIndex({ product_id: 1 }, { unique: true });
db.catalog.createIndex({ category: 1 });
db.catalog.createIndex({ name: "text", description: "text" }, { default_language: "french" });

const now = new Date();
const p = (id, name, category, price, tags, description, attributes) => ({
  product_id: NumberInt(id), name, category, price_cents: NumberInt(price), status: "active",
  tags, description, attributes, indexed_at: now,
});

db.catalog.insertMany([
  p(1, "Casque Bluetooth Aura", "Audio", 7999, ["casque", "bluetooth"], "Casque circum-aural à réduction de bruit", { autonomie_h: 30, couleur: ["noir", "blanc"] }),
  p(2, "Écouteurs sans fil Pulse", "Audio", 4999, ["écouteurs"], "Écouteurs intra-auriculaires avec étui de charge", { autonomie_h: 8, couleur: ["noir", "bleu"] }),
  p(3, "Enceinte portable Boom", "Audio", 8999, ["enceinte"], "Enceinte étanche pour l'extérieur", { autonomie_h: 12, etancheite: "IPX7" }),
  p(4, "Casque studio Pro X", "Audio", 24999, ["casque", "studio"], "Casque de monitoring professionnel filaire", { filaire: true, impedance_ohm: 80 }),
  p(5, "Baskets Runner", "Chaussures", 8999, ["running"], "Chaussures de course légères", { pointure: [38, 39, 40, 41, 42, 43, 44, 45], couleur: ["blanc", "gris"] }),
  p(6, "Chaussures de trail Summit", "Chaussures", 12999, ["trail"], "Accroche renforcée pour sentiers", { pointure: [39, 40, 41, 42, 43, 44], couleur: ["vert"] }),
  p(7, "Sandales Riviera", "Chaussures", 3999, ["été"], "Sandales confortables", { pointure: [36, 37, 38, 39, 40, 41], couleur: ["beige"] }),
  p(8, "Bottines Urban", "Chaussures", 14999, ["cuir"], "Bottines en cuir pleine fleur", { pointure: [37, 38, 39, 40, 41, 42, 43], couleur: ["marron", "noir"] }),
  p(9, "Chargeur USB-C 65W", "Accessoires", 3499, ["chargeur"], "Chargeur rapide GaN", { puissance_w: 65 }),
  p(10, "Câble USB-C tressé 2 m", "Accessoires", 1299, ["câble"], "Câble robuste 100 W", { longueur_m: 2, puissance_w: 100 }),
  p(11, "Batterie externe 20000 mAh", "Accessoires", 3999, ["batterie"], "Batterie nomade double port", { capacite_mah: 20000 }),
  p(12, "Support téléphone voiture", "Accessoires", 1999, ["voiture"], "Support magnétique", { fixation: "grille d'aération" }),
  p(13, "Montre connectée Fit", "Wearables", 19999, ["montre"], "Suivi sportif et GPS", { autonomie_j: 7, etancheite: "5 ATM" }),
  p(14, "Bracelet d'activité Move", "Wearables", 5999, ["bracelet"], "Podomètre et sommeil", { autonomie_j: 14 }),
  p(15, "Clavier mécanique K1", "Informatique", 10999, ["clavier"], "Clavier mécanique rétroéclairé", { switch: "brown", disposition: "AZERTY" }),
  p(16, "Souris ergonomique M3", "Informatique", 4999, ["souris"], "Souris verticale sans fil", { dpi: 4000 }),
  p(17, "Écran 27 pouces QHD", "Informatique", 32999, ["écran"], "Dalle IPS 2560x1440 165 Hz", { taille_pouces: 27, frequence_hz: 165 }),
  p(18, "Webcam HD 1080p", "Informatique", 6999, ["webcam"], "Webcam avec micro stéréo", { resolution: "1080p" }),
  p(19, "Sac à dos Urbain", "Bagagerie", 5999, ["sac"], "Sac à dos 25 L avec compartiment PC", { volume_l: 25 }),
  p(20, "Valise cabine Jet", "Bagagerie", 12999, ["valise"], "Valise cabine 4 roues", { volume_l: 40, roues: 4 }),
]);

// Compteur pour attribuer les product_id des nouveaux produits
db.counters.insertOne({ _id: "product_id", seq: NumberInt(20) });
