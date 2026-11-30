import {
  Injectable,
  UnauthorizedException,
  type CanActivate,
  type ExecutionContext,
} from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import { jwtVerify, type JWTPayload } from 'jose';
import { publicRouteKey, rolesKey, type AuthenticatedRequest } from './auth-decorators';
import { SharedConfig } from './shared-config';

@Injectable()
export class JwtGuard implements CanActivate {
  constructor(
    private readonly reflector: Reflector,
    private readonly config: SharedConfig,
  ) {}

  async canActivate(context: ExecutionContext) {
    const targets = [context.getHandler(), context.getClass()];
    if (this.reflector.getAllAndOverride<boolean>(publicRouteKey, targets)) return true;

    const request = context.switchToHttp().getRequest<AuthenticatedRequest>();
    const token = /^Bearer +(\S+)$/i.exec(request.get('authorization') ?? '')?.[1];
    if (!token) throw new UnauthorizedException('Bearer access token required');

    let payload: JWTPayload;
    try {
      ({ payload } = await jwtVerify(token, this.config.jwtPublicKey, {
        algorithms: ['RS256'],
        requiredClaims: ['sub', 'exp'],
      }));
    } catch {
      throw new UnauthorizedException('Invalid access token');
    }

    const roles = payload.roles === undefined ? [] : payload.roles;
    if (
      typeof payload.sub !== 'string' ||
      !payload.sub.trim() ||
      !Array.isArray(roles) ||
      !roles.every((role) => typeof role === 'string')
    ) {
      throw new UnauthorizedException('Invalid access token');
    }

    request.user = { ...payload, sub: payload.sub, roles };
    return true;
  }
}

@Injectable()
export class RolesGuard implements CanActivate {
  constructor(private readonly reflector: Reflector) {}

  canActivate(context: ExecutionContext) {
    const targets = [context.getHandler(), context.getClass()];
    if (this.reflector.getAllAndOverride<boolean>(publicRouteKey, targets)) return true;

    const roles = this.reflector.getAllAndOverride<string[]>(rolesKey, targets);
    if (!roles?.length) return true;

    const { user } = context.switchToHttp().getRequest<AuthenticatedRequest>();
    return roles.some((role) => user?.roles.includes(role));
  }
}
