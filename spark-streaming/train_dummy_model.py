import joblib
from sklearn.linear_model import LogisticRegression
import numpy as np

def train():
    print("Training dummy model...")
    # Generate some dummy data
    np.random.seed(42)
    # 3 features
    X = np.random.rand(1000, 3) * 100
    # Simple rule: if sum > 150, class 1 else 0
    y = (X.sum(axis=1) > 150).astype(int)
    
    model = LogisticRegression()
    model.fit(X, y)
    
    joblib.dump(model, "model.joblib")
    print("Dummy model saved to model.joblib")

if __name__ == "__main__":
    train()
