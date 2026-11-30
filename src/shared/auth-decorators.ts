import { createParamDecorator, SetMetadata, type ExecutionContext } from '@nestjs/common';
import type { Request } from 'express';
import type { JWTPayload } from 'jose';

export const publicRouteKey = Symbol('public-route');
export const rolesKey = Symbol('roles');

export type AuthenticatedUser = JWTPayload & {
  sub: string;
  roles: string[];
};

export type AuthenticatedRequest = Request & {
  user?: AuthenticatedUser;
};

export const Public = () => SetMetadata(publicRouteKey, true);

export const Roles = (...roles: string[]) => SetMetadata(rolesKey, roles);

export const CurrentUser = createParamDecorator(
  (_data: undefined, context: ExecutionContext) =>
    context.switchToHttp().getRequest<AuthenticatedRequest>().user,
);
