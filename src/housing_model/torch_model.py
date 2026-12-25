"""Red neuronal en PyTorch con embeddings para las categóricas.

Mejora el modelo del spec original en lo que lo hacía inservible:
- la colonia y la alcaldía entran por capas de embedding, no como un entero que la
  red trataría como magnitud (Condesa=12 no es "menos" que Roma=87);
- las numéricas se estandarizan;
- el objetivo es log(precio/m²), con split y métricas reales.

El preprocesador (vocabularios de categorías y escalador) se guarda junto con los
pesos para reproducir exactamente la inferencia en la API.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import pandas as pd
import torch
from torch import nn

from housing_model.data import Dataset

_UNKNOWN = "__UNK__"


@dataclass
class Preprocessor:
    """Convierte el DataFrame de features en tensores para la red.

    - categóricas: cada valor -> índice entero; los no vistos van a un índice reservado.
    - numéricas: media/desv del train; nulos -> media (índice 0 tras estandarizar).
    """

    categorical: list[str]
    numeric: list[str]
    vocabs: dict[str, dict[str, int]] = field(default_factory=dict)
    means: dict[str, float] = field(default_factory=dict)
    stds: dict[str, float] = field(default_factory=dict)

    @classmethod
    def fit(cls, X: pd.DataFrame, categorical: list[str], numeric: list[str]) -> Preprocessor:
        pp = cls(categorical=categorical, numeric=numeric)
        for col in categorical:
            values = X[col].astype("string").fillna(_UNKNOWN).unique().tolist()
            # índice 0 reservado para desconocido
            pp.vocabs[col] = {_UNKNOWN: 0} | {v: i + 1 for i, v in enumerate(sorted(values))}
        for col in numeric:
            series = pd.to_numeric(X[col], errors="coerce")
            mean = series.mean()
            std = series.std()
            # Una columna del todo vacía (p. ej. area_land_m2 sin datos) daría NaN:
            # media 0 y desv 1 la dejan en ceros tras estandarizar, sin romper la red.
            pp.means[col] = float(mean) if pd.notna(mean) else 0.0
            pp.stds[col] = float(std) if pd.notna(std) and std > 0 else 1.0
        return pp

    def cardinalities(self) -> dict[str, int]:
        return {col: len(vocab) for col, vocab in self.vocabs.items()}

    def transform(self, X: pd.DataFrame) -> tuple[torch.Tensor, torch.Tensor]:
        cat = np.zeros((len(X), len(self.categorical)), dtype=np.int64)
        for j, col in enumerate(self.categorical):
            vocab = self.vocabs[col]
            values = X[col].astype("string").fillna(_UNKNOWN)
            cat[:, j] = values.map(lambda v, vocab=vocab: vocab.get(v, 0)).to_numpy()
        num = np.zeros((len(X), len(self.numeric)), dtype=np.float32)
        for j, col in enumerate(self.numeric):
            series = pd.to_numeric(X[col], errors="coerce").fillna(self.means[col])
            num[:, j] = ((series - self.means[col]) / self.stds[col]).to_numpy()
        return torch.from_numpy(cat), torch.from_numpy(num)


class HousingPriceNet(nn.Module):
    def __init__(self, cardinalities: dict[str, int], n_numeric: int, hidden: int = 64) -> None:
        super().__init__()
        self.embeddings = nn.ModuleList()
        emb_total = 0
        for card in cardinalities.values():
            dim = int(min(50, round(1.6 * card**0.56)))  # regla práctica
            dim = max(dim, 2)
            self.embeddings.append(nn.Embedding(card, dim))
            emb_total += dim
        self.net = nn.Sequential(
            nn.Linear(emb_total + n_numeric, hidden),
            nn.ReLU(),
            nn.BatchNorm1d(hidden),
            nn.Dropout(0.2),
            nn.Linear(hidden, hidden // 2),
            nn.ReLU(),
            nn.Linear(hidden // 2, 1),
        )

    def forward(self, cat: torch.Tensor, num: torch.Tensor) -> torch.Tensor:
        embs = [emb(cat[:, j]) for j, emb in enumerate(self.embeddings)]
        x = torch.cat([*embs, num], dim=1)
        return self.net(x).squeeze(1)


@dataclass
class TorchModel:
    net: HousingPriceNet
    pp: Preprocessor

    # Recorte del log del precio/m² a un rango sano (~$500 a ~$3M por m²).
    # Evita que una predicción extrema desborde al exponenciar.
    LOG_CLIP = (6.0, 15.0)

    def predict_log(self, X: pd.DataFrame) -> np.ndarray:
        self.net.eval()
        cat, num = self.pp.transform(X)
        with torch.no_grad():
            out = self.net(cat, num).numpy()
        return np.clip(out, *self.LOG_CLIP)

    def predict_price_m2(self, X: pd.DataFrame) -> np.ndarray:
        return np.exp(self.predict_log(X))


def train_torch(
    ds: Dataset,
    train_idx: np.ndarray,
    val_idx: np.ndarray,
    seed: int = 42,
    epochs: int = 200,
    batch_size: int = 128,
    lr: float = 1e-3,
    patience: int = 20,
) -> TorchModel:
    torch.manual_seed(seed)
    np.random.seed(seed)
    pp = Preprocessor.fit(ds.X.iloc[train_idx], ds.categorical, ds.numeric)
    cat_all, num_all = pp.transform(ds.X)
    y = torch.tensor(ds.y, dtype=torch.float32)

    tr, va = torch.tensor(train_idx), torch.tensor(val_idx)
    net = HousingPriceNet(pp.cardinalities(), len(ds.numeric))
    opt = torch.optim.Adam(net.parameters(), lr=lr, weight_decay=1e-5)
    loss_fn = nn.MSELoss()

    best_val, best_state, bad = float("inf"), None, 0
    for _ in range(epochs):
        net.train()
        perm = tr[torch.randperm(len(tr))]
        for i in range(0, len(perm), batch_size):
            b = perm[i : i + batch_size]
            if len(b) < 2:  # BatchNorm necesita >1 muestra
                continue
            opt.zero_grad()
            pred = net(cat_all[b], num_all[b])
            loss = loss_fn(pred, y[b])
            loss.backward()
            opt.step()
        net.eval()
        with torch.no_grad():
            val_loss = loss_fn(net(cat_all[va], num_all[va]), y[va]).item()
        if val_loss < best_val - 1e-4:
            best_val = val_loss
            best_state = {k: v.clone() for k, v in net.state_dict().items()}
            bad = 0
        else:
            bad += 1
            if bad >= patience:
                break
    if best_state is not None:
        net.load_state_dict(best_state)
    return TorchModel(net=net, pp=pp)
