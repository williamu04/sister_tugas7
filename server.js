import { createYoga } from 'graphql-yoga';
import { makeExecutableSchema } from '@graphql-tools/schema';
import { EventEmitter } from 'events';
import { createServer } from 'node:http';

const database = {
  orders: [],
  users: [
    { id: '1', name: 'John Doe', email: 'john@example.com' },
    { id: '2', name: 'Jane Smith', email: 'jane@example.com' }
  ]
};

const pubsub = new EventEmitter();
pubsub.setMaxListeners(100); 
const publishEvent = (eventName, data) => {
  console.log(`[PUB-SUB] Publishing event: ${eventName}`, data);
  pubsub.emit(eventName, data);
};

const subscribeEvent = (eventName, callback) => {
  pubsub.on(eventName, callback);
};

class Pipeline {
  constructor(name) {
    this.name = name;
    this.stages = [];
  }

  addStage(stageName, processor) {
    this.stages.push({ name: stageName, processor });
    return this;
  }

  async execute(data) {
    console.log(`\n[PIPELINE] Starting: ${this.name}`);
    console.log(`[PIPELINE] Input:`, data);

    let result = data;
    for (const stage of this.stages) {
      try {
        console.log(`[PIPELINE] Stage: ${stage.name}`);
        result = await stage.processor(result);
        console.log(`[PIPELINE] Stage output:`, result);
      } catch (error) {
        console.error(`[PIPELINE] Error in stage ${stage.name}:`, error.message);
        throw new Error(`Pipeline failed at stage: ${stage.name}`);
      }
    }

    console.log(`[PIPELINE] Completed: ${this.name}\n`);
    return result;
  }
}

const orderPipeline = new Pipeline('OrderProcessing')
  .addStage('Validate', async (order) => {
    if (!order.userId || !order.items || order.items.length === 0) {
      throw new Error('Invalid order: missing userId or items');
    }
    return { ...order, status: 'validated' };
  })
  .addStage('Enrich User Data', async (order) => {
    const user = database.users.find(u => u.id === order.userId);
    if (!user) throw new Error('User not found');
    return { ...order, user, status: 'enriched' };
  })
  .addStage('Calculate Total', async (order) => {
    const total = order.items.reduce((sum, item) => sum + item.price, 0);
    const tax = total * 0.1;
    return { ...order, total, tax, finalTotal: total + tax, status: 'calculated' };
  })
  .addStage('Apply Discount', async (order) => {
    const discount = order.finalTotal > 100 ? order.finalTotal * 0.1 : 0;
    return { ...order, discount, finalTotal: order.finalTotal - discount, status: 'discounted' };
  })
  .addStage('Save to Database', async (order) => {
    const savedOrder = {
      id: String(database.orders.length + 1),
      ...order,
      createdAt: new Date().toISOString(),
      status: 'completed'
    };
    database.orders.push(savedOrder);
    return savedOrder;
  });

const typeDefs = `
  type User {
    id: ID!
    name: String!
    email: String!
  }

  type OrderItem {
    productName: String!
    quantity: Int!
    price: Float!
  }

  type Order {
    id: ID!
    userId: ID!
    user: User
    items: [OrderItem!]!
    total: Float!
    tax: Float!
    discount: Float!
    finalTotal: Float!
    status: String!
    createdAt: String!
  }

  type Query {
    # Get single user
    user(id: ID!): User

    # Get all users
    users: [User!]!

    # Get single order
    order(id: ID!): Order

    # Get all orders
    orders: [Order!]!

    # Health check
    health: String!
  }

  type Mutation {
    # Create new order - triggers pipeline
    createOrder(userId: ID!, items: [OrderItemInput!]!): Order!

    # Add user
    addUser(name: String!, email: String!): User!
  }

  input OrderItemInput {
    productName: String!
    quantity: Int!
    price: Float!
  }

  type Subscription {
    # Listen for new orders
    orderCreated: Order!

    # Listen for all events
    eventLog: String!
  }
`;

const resolvers = {
  Query: {
    user: (_, { id }) => {
      console.log(`[REQUEST-REPLY] Query user: ${id}`);
      const user = database.users.find(u => u.id === id);
      return user || null;
    },

    users: () => {
      console.log(`[REQUEST-REPLY] Query all users`);
      return database.users;
    },

    order: (_, { id }) => {
      console.log(`[REQUEST-REPLY] Query order: ${id}`);
      const order = database.orders.find(o => o.id === id);
      return order || null;
    },

    orders: () => {
      console.log(`[REQUEST-REPLY] Query all orders`);
      return database.orders;
    },

    health: () => {
      console.log(`[REQUEST-REPLY] Health check`);
      return `Server is running. Orders: ${database.orders.length}, Users: ${database.users.length}`;
    }
  },

  Mutation: {
    createOrder: async (_, { userId, items }) => {
      console.log(`[REQUEST-REPLY] Mutation createOrder for user: ${userId}`);

      try {
        const order = await orderPipeline.execute({ userId, items });

        publishEvent('order:created', order);

        return order;
      } catch (error) {
        throw new Error(`Failed to create order: ${error.message}`);
      }
    },

    addUser: (_, { name, email }) => {
      console.log(`[REQUEST-REPLY] Mutation addUser: ${name}`);
      const newUser = {
        id: String(database.users.length + 1),
        name,
        email
      };
      database.users.push(newUser);

      publishEvent('user:created', newUser);

      return newUser;
    }
  },

  Subscription: {
    orderCreated: {
      subscribe: async function* () {
        console.log(`[PUB-SUB] New subscriber: orderCreated`);
        
        let resolve;
        const queue = [];
        const waitForEvent = new Promise(r => { resolve = r; });

        const handler = (order) => {
          queue.push(order);
          resolve();
        };

        subscribeEvent('order:created', handler);

        try {
          while (true) {
            await Promise.race([
              waitForEvent,
              new Promise(r => setTimeout(r, 60000)) ]);

            while (queue.length > 0) {
              const order = queue.shift();
              yield { orderCreated: order };
            }
          }
        } finally {
          pubsub.off('order:created', handler);
          console.log(`[PUB-SUB] Subscriber unsubscribed: orderCreated`);
        }
      }
    },

    eventLog: {
      subscribe: async function* () {
        console.log(`[PUB-SUB] New subscriber: eventLog`);
        
        const queue = [];
        let resolve;
        const waitForEvent = new Promise(r => { resolve = r; });

        const handler = (data) => {
          queue.push(data);
          resolve();
        };

        subscribeEvent('order:created', handler);
        subscribeEvent('user:created', handler);

        try {
          while (true) {
            await Promise.race([
              waitForEvent,
              new Promise(r => setTimeout(r, 60000))
            ]);

            while (queue.length > 0) {
              const data = queue.shift();
              const msg = typeof data === 'object' ? JSON.stringify(data) : String(data);
              yield { eventLog: `[${new Date().toISOString()}] Event: ${msg}` };
            }
          }
        } finally {
          pubsub.off('order:created', handler);
          pubsub.off('user:created', handler);
          console.log(`[PUB-SUB] Subscriber unsubscribed: eventLog`);
        }
      }
    }
  }
};

const schema = makeExecutableSchema({ typeDefs, resolvers });

const yoga = createYoga({ schema });

const server = createServer(yoga);

const PORT = process.env.PORT || 4000;

server.listen(Number(PORT), () => {
  console.log(`\n${'='.repeat(60)}`);
  console.log(`GraphQL Server running on http://localhost:${PORT}/graphql`);
  console.log(`${'='.repeat(60)}`);
  console.log(`1. REQUEST-REPLY Query:`);
  console.log(`   query { users { id name email } }`);
  console.log(`\n2. REQUEST-REPLY Mutation:`);
  console.log(`   mutation {`);
  console.log(`     createOrder(userId: "1", items: [{productName: "Laptop", quantity: 1, price: 150}]) {`);
  console.log(`       id status finalTotal`);
  console.log(`     }`);
  console.log(`   }`);
  console.log(`\n3. PUB-SUB Subscription:`);
  console.log(`   subscription { orderCreated { id status finalTotal } }`);
  console.log(`\n${'='.repeat(60)}\n`);
});
