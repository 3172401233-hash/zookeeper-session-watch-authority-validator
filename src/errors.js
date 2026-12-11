export class ZooKeeperAuthorityError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = "ZooKeeperAuthorityError";
    this.code = code;
    this.details = details;
  }

  toJSON() {
    return { name: this.name, code: this.code, message: this.message, details: this.details };
  }
}

export class CapacityExceededError extends ZooKeeperAuthorityError {
  constructor(container, reason, details = {}) {
    super("CAPACITY_EXCEEDED", `${container} capacity exceeded: ${reason}`, { container, ...details });
    this.name = "CapacityExceededError";
  }
}
